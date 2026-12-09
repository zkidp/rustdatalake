use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use datafusion::{
    arrow::array::{Array, Date32Array, Decimal128Array, Int64Array, StringArray},
    catalog::{MemorySchemaProvider, SchemaProvider},
    datasource::MemTable,
};
use rdl_loader::{BANK_TABLES, BankGenerator, BankParams, bank::bank_date};

use super::*;
use crate::{adapter::from_arrow_batches, compare::Cell};

fn queries_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../bench/queries/bank")
}

#[test]
fn as_of_dates_and_rebase() -> Result<(), BenchError> {
    assert_eq!(iso_date(0), "1970-01-01");
    let base = AsOfDates::for_day(BANK_BASE_DAYS);
    assert_eq!(base.as_of, "2026-03-31");
    assert_eq!(base.month_start, "2026-03-01");
    assert_eq!(base.year_start, "2026-01-01");
    assert_eq!(base.window_start, "2026-03-02");
    let incr = AsOfDates::for_day(BANK_INCREMENTAL_DAY);
    assert_eq!(incr.as_of, "2026-04-01");
    assert_eq!(incr.month_start, "2026-04-01");
    assert_eq!(incr.window_start, "2026-03-03");

    let sql = "WHERE d BETWEEN DATE '2026-03-01' AND DATE '2026-03-31' OR d >= DATE '2026-03-02'";
    assert_eq!(rebase_date_literals(sql, BANK_BASE_DAYS)?, sql);
    assert_eq!(
        rebase_date_literals(sql, BANK_INCREMENTAL_DAY)?,
        "WHERE d BETWEEN DATE '2026-04-01' AND DATE '2026-04-01' OR d >= DATE '2026-03-03'"
    );
    assert!(rebase_date_literals("DATE '2025-12-31'", BANK_INCREMENTAL_DAY).is_err());

    // Every shipped query only uses the documented as-of literals and has a provenance header.
    for query in &BANK_QUERIES {
        let raw = fs::read_to_string(queries_dir().join(query.sql_filename)).map_err(|source| {
            BenchError::Io {
                path: queries_dir().join(query.sql_filename),
                source,
            }
        })?;
        assert!(
            raw.contains("T29 simulated bank daily P&L job"),
            "{}",
            query.name
        );
        assert!(!raw.to_ascii_uppercase().contains("CURRENT_DATE"));
        let rebased = load_bank_sql(&queries_dir(), query, BANK_INCREMENTAL_DAY)?;
        assert!(!rebased.contains("2026-03-31"), "{}", query.name);
        assert!(!rebased.contains("--"), "{}", query.name);
    }
    Ok(())
}

#[test]
fn spark_plans_and_event_logs_are_summarized() {
    let plan = "AdaptiveSparkPlan isFinalPlan=true\n+- == Final Plan ==\n   *(5) Project [a#1]\n   +- *(5) SortMergeJoin [a#1], [b#2], FullOuter\n      :- *(2) BroadcastHashJoin [x#3], [y#4], Inner, BuildRight, false\n      +- *(4) BroadcastHashJoin [x#5], [y#6], LeftAnti, BuildRight, false\n+- == Initial Plan ==\n   SortMergeJoin [a#1], [b#2], FullOuter\n   +- SortMergeJoin [x#3], [y#4], Inner\n";
    assert_eq!(
        spark_join_summary(plan),
        "BroadcastHashJoin[Inner]×1; BroadcastHashJoin[LeftAnti]×1; SortMergeJoin[FullOuter]×1"
    );

    // Spark 4 formatted plan text (as written to event logs).
    let formatted = "== Physical Plan ==
AdaptiveSparkPlan (9)
+- == Final Plan ==
   +- * BroadcastHashJoin LeftOuter BuildRight (7)
      :- * SortMergeJoin Inner (4)
+- == Initial Plan ==
   SortMergeJoin Inner (8)
";
    assert_eq!(
        spark_join_summary(formatted),
        "BroadcastHashJoin[LeftOuter]×1; SortMergeJoin[Inner]×1"
    );

    let log = [
        r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":3,"description":"SELECT '__RDL_BEGIN_4__'","physicalPlanDescription":"== Physical Plan ==\nLocalTableScan","time":1000}"#,
        r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":4,"description":"SELECT ...","physicalPlanDescription":"== Physical Plan ==\nAdaptiveSparkPlan isFinalPlan=false\n+- SortMergeJoin [a#1], [b#2], Inner\n","time":1100}"#,
        r#"{"Event":"SparkListenerJobStart","Job ID":7,"Stage IDs":[11,12],"Properties":{"spark.sql.execution.id":"4"}}"#,
        r#"{"Event":"SparkListenerTaskEnd","Stage ID":12,"Task Metrics":{"Disk Bytes Spilled":2048,"Memory Bytes Spilled":4096}}"#,
        r#"{"Event":"SparkListenerTaskEnd","Stage ID":12,"Task Metrics":{"Disk Bytes Spilled":1024,"Memory Bytes Spilled":0}}"#,
        r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate","executionId":4,"physicalPlanDescription":"AdaptiveSparkPlan isFinalPlan=true\n+- == Final Plan ==\n   BroadcastHashJoin [a#1], [b#2], Inner, BuildRight, false\n+- == Initial Plan ==\n   SortMergeJoin [a#1], [b#2], Inner\n"}"#,
        r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":4,"time":5000}"#,
        "not json",
    ]
    .join("\n");
    let executions = parse_spark_event_log(&log);
    assert_eq!(executions.len(), 2);
    let attributed = attribute_spark_executions(&executions, 900, 5200);
    assert_eq!(attributed.executions, 1);
    assert_eq!(attributed.disk_bytes_spilled, 3072);
    assert_eq!(attributed.memory_bytes_spilled, 4096);
    assert_eq!(attributed.joins, "BroadcastHashJoin[Inner]×1");
}

#[test]
fn query_window_peak_and_cpu() {
    let sample = |ts: &str, container: &str, mem: u64, cpu: u64| ResourceSample {
        stack: "r".into(),
        scale: "1".into(),
        phase: "warm".into(),
        ts: ts.into(),
        container: container.into(),
        mem_bytes: mem,
        cpu_usec: cpu,
    };
    let window = QueryWindow {
        round: 1,
        qid: 9,
        start_epoch_ms: 0,
        end_epoch_ms: 0,
        start: vec![sample("t1", "a", 100, 1_000_000), sample("t1", "b", 50, 0)],
        end: vec![
            sample("t4", "a", 120, 4_000_000),
            sample("t4", "b", 60, 500_000),
        ],
    };
    let round = vec![
        sample("t0", "a", 999, 0),
        sample("t2", "a", 400, 2_000_000),
        sample("t2", "b", 80, 0),
        sample("t3", "a", 300, 3_000_000),
        sample("t5", "a", 9_999, 0),
    ];
    let (peak, cpu) = window_metrics(&window, &round);
    assert_eq!(peak, Some(330.0));
    assert_eq!(cpu, Some(3.5));
}

// ---------------------------------------------------------------------------------------------
// End-to-end over the tiny generated ledger: run all 12 steps through DataFusion and check
// P1, P4 and P7 against straightforward hand-written computations over the same rows.

struct Ledger {
    entries: Vec<(i64, i32, i64, i64, String, bool, i128)>,
    category: BTreeMap<i64, (Option<String>, String)>,
    fx: BTreeMap<(i32, String), i128>,
    budget: BTreeMap<(i64, i64, i32, i32), i128>,
}

fn ledger(batches: &BTreeMap<&str, Vec<RecordBatch>>) -> Ledger {
    fn c<'a, T: 'static>(b: &'a RecordBatch, name: &str) -> &'a T {
        b.column_by_name(name)
            .and_then(|a| a.as_any().downcast_ref::<T>())
            .expect("typed column")
    }
    let mut out = Ledger {
        entries: Vec::new(),
        category: BTreeMap::new(),
        fx: BTreeMap::new(),
        budget: BTreeMap::new(),
    };
    for b in &batches["gl_entry"] {
        let (batch, date, branch, gl, ccy, dc, amt) = (
            c::<Int64Array>(b, "batch_id"),
            c::<Date32Array>(b, "posting_date"),
            c::<Int64Array>(b, "branch_id"),
            c::<Int64Array>(b, "gl_account_id"),
            c::<StringArray>(b, "currency"),
            c::<StringArray>(b, "debit_credit"),
            c::<Decimal128Array>(b, "amount"),
        );
        for i in 0..b.num_rows() {
            out.entries.push((
                batch.value(i),
                date.value(i),
                branch.value(i),
                gl.value(i),
                ccy.value(i).to_owned(),
                dc.value(i) == "D",
                amt.value(i),
            ));
        }
    }
    for b in &batches["gl_account"] {
        let (id, cat, side) = (
            c::<Int64Array>(b, "gl_account_id"),
            c::<StringArray>(b, "pnl_category"),
            c::<StringArray>(b, "normal_side"),
        );
        for i in 0..b.num_rows() {
            let category = (!cat.is_null(i)).then(|| cat.value(i).to_owned());
            out.category
                .insert(id.value(i), (category, side.value(i).to_owned()));
        }
    }
    for b in &batches["fx_rate"] {
        let (date, ccy, rate) = (
            c::<Date32Array>(b, "rate_date"),
            c::<StringArray>(b, "currency"),
            c::<Decimal128Array>(b, "rate_to_cny"),
        );
        for i in 0..b.num_rows() {
            out.fx
                .insert((date.value(i), ccy.value(i).to_owned()), rate.value(i));
        }
    }
    for b in &batches["budget"] {
        let (branch, gl, year, month, amount) = (
            c::<Int64Array>(b, "branch_id"),
            c::<Int64Array>(b, "gl_account_id"),
            c::<datafusion::arrow::array::Int32Array>(b, "budget_year"),
            c::<datafusion::arrow::array::Int32Array>(b, "budget_month"),
            c::<Decimal128Array>(b, "amount"),
        );
        for i in 0..b.num_rows() {
            out.budget.insert(
                (branch.value(i), gl.value(i), year.value(i), month.value(i)),
                amount.value(i),
            );
        }
    }
    out
}

/// Round a scale-8 value to scale 2, half away from zero (what CAST does in both engines).
fn round8to2(v: i128) -> i128 {
    let half = 500_000;
    if v >= 0 {
        (v + half) / 1_000_000
    } else {
        -((-v + half) / 1_000_000)
    }
}

fn cents(cell: &Cell) -> i128 {
    match cell {
        Cell::Value(s) => {
            let (int, frac) = s.split_once('.').unwrap_or((s, "0"));
            let negative = int.starts_with('-');
            let whole: i128 = int.trim_start_matches('-').parse().expect("integer part");
            let frac: i128 = format!("{frac:0<2}")[..2].parse().expect("cents");
            let v = whole * 100 + frac;
            if negative { -v } else { v }
        }
        Cell::Null => panic!("unexpected NULL"),
    }
}

fn int(cell: &Cell) -> i64 {
    match cell {
        Cell::Value(s) => s.parse().expect("integer"),
        Cell::Null => panic!("unexpected NULL"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tiny_ledger_runs_all_steps_and_matches_hand_computed_p1_p4_p7() -> Result<(), BenchError> {
    let generator = BankGenerator::new(&BankParams::tiny(20_261_208));
    let ctx = SessionContext::new();
    let schema = Arc::new(MemorySchemaProvider::new());
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("bank", schema.clone())
        .map_err(|e| BenchError::Config(e.to_string()))?;
    let mut all: BTreeMap<&str, Vec<RecordBatch>> = BTreeMap::new();
    for name in BANK_TABLES {
        let data = generator.table(name, BANK_BASE_DAYS)?;
        let table_schema = data.schema.clone();
        let batches = data.collect()?;
        let mem = MemTable::try_new(table_schema, vec![batches.clone()])
            .map_err(|e| BenchError::Config(e.to_string()))?;
        schema
            .register_table(name.to_owned(), Arc::new(mem))
            .map_err(|e| BenchError::Config(e.to_string()))?;
        all.insert(name, batches);
    }
    let reference = ledger(&all);

    let mut results = BTreeMap::new();
    for query in &BANK_QUERIES {
        let sql = load_bank_sql(&queries_dir(), query, BANK_BASE_DAYS)?;
        let exec = execute_with_metrics(&ctx, &sql)
            .await
            .map_err(|e| BenchError::Config(format!("{}: {e}", query.name)))?;
        let rs = retype(from_arrow_batches(&exec.batches)?, query);
        assert_eq!(rs.columns.len(), query.columns.len(), "{}", query.name);
        if !query.writes && query.id != 7 {
            assert!(!rs.rows.is_empty(), "{} returned no rows", query.name);
        }
        if [9, 10, 12].contains(&query.id) {
            assert!(
                exec.joins.contains("Join"),
                "{}: {}",
                query.name,
                exec.joins
            );
        }
        results.insert(query.id, rs);
    }

    // P8 appended exactly the P1 rows for the as-of date.
    let count = execute_with_metrics(&ctx, &pnl_daily_count_sql(BANK_BASE_DAYS)).await?;
    let written = from_arrow_batches(&count.batches)?;
    assert_eq!(int(&written.rows[0][0]) as usize, results[&1].rows.len());

    let as_of = bank_date(BANK_BASE_DAYS);
    let month_start = bank_date(60);
    let pnl = |gl: i64| reference.category[&gl].0.clone();

    // P1: per branch × category, signed (credit positive) and converted at the day's rate.
    let mut p1: BTreeMap<(i64, String), (i128, i64)> = BTreeMap::new();
    for (_, date, branch, gl, ccy, debit, amount) in &reference.entries {
        if *date != as_of {
            continue;
        }
        let Some(cat) = pnl(*gl) else { continue };
        let signed = if *debit { -amount } else { *amount };
        let e = p1.entry((*branch, cat)).or_default();
        e.0 += signed * reference.fx[&(*date, ccy.clone())];
        e.1 += 1;
    }
    let got: BTreeMap<(i64, String), (i128, i64)> = results[&1]
        .rows
        .iter()
        .map(|r| {
            let Cell::Value(cat) = &r[2] else {
                panic!("category")
            };
            ((int(&r[0]), cat.clone()), (cents(&r[3]), int(&r[4])))
        })
        .collect();
    let expected: BTreeMap<(i64, String), (i128, i64)> = p1
        .into_iter()
        .map(|(k, (v, n))| (k, (round8to2(v), n)))
        .collect();
    assert!(!expected.is_empty());
    assert_eq!(got, expected, "P1");

    // P7: batches whose debit minus credit is not zero.
    let mut net: BTreeMap<i64, i128> = BTreeMap::new();
    for (batch, _, _, _, _, debit, amount) in &reference.entries {
        *net.entry(*batch).or_default() += if *debit { *amount } else { -amount };
    }
    let expected: Vec<(i64, i128)> = net.into_iter().filter(|(_, v)| *v != 0).collect();
    let got: Vec<(i64, i128)> = results[&7]
        .rows
        .iter()
        .map(|r| (int(&r[0]), cents(&r[5])))
        .collect();
    assert!(
        !expected.is_empty(),
        "tiny fixture must inject unbalanced batches"
    );
    assert_eq!(got, expected, "P7");

    // P4: MTD actual (natural sign) vs March budget, top 50 by |variance|.
    let mut actual: BTreeMap<(i64, i64), i128> = BTreeMap::new();
    for (_, date, branch, gl, ccy, debit, amount) in &reference.entries {
        if *date < month_start || *date > as_of || pnl(*gl).is_none() {
            continue;
        }
        let natural_debit = reference.category[gl].1 == "D";
        let signed = if *debit == natural_debit {
            *amount
        } else {
            -amount
        };
        *actual.entry((*branch, *gl)).or_default() += signed * reference.fx[&(*date, ccy.clone())];
    }
    let mut rows: Vec<(i64, i64, i128, i128, i128)> = actual
        .into_iter()
        .filter_map(|((branch, gl), v)| {
            let budget = *reference.budget.get(&(branch, gl, 2026, 3))?;
            let a = round8to2(v);
            Some((branch, gl, a, budget, a - budget))
        })
        .collect();
    rows.sort_by(|x, y| {
        y.4.abs()
            .cmp(&x.4.abs())
            .then(x.0.cmp(&y.0))
            .then(x.1.cmp(&y.1))
    });
    rows.truncate(50);
    assert!(!rows.is_empty());
    let got: Vec<(i64, i64, i128, i128, i128)> = results[&4]
        .rows
        .iter()
        .map(|r| {
            (
                int(&r[0]),
                int(&r[1]),
                cents(&r[2]),
                cents(&r[3]),
                cents(&r[4]),
            )
        })
        .collect();
    assert_eq!(got, rows, "P4");
    for (r, (_, _, _, budget, variance)) in results[&4].rows.iter().zip(&rows) {
        let Cell::Value(ratio) = &r[5] else {
            panic!("ratio")
        };
        let ratio: f64 = ratio.parse().expect("ratio");
        let expected = (*variance as f64 / *budget as f64 * 10_000.0).round() / 10_000.0;
        assert!(
            (ratio - expected).abs() < 1e-9,
            "P4 ratio {ratio} vs {expected}"
        );
    }

    // Exact decimal columns survive the Arrow adapter without float conversion.
    let p9 = &results[&9];
    assert!(
        p9.rows
            .iter()
            .all(|r| matches!(&r[3], Cell::Value(v) if v.contains('.')))
    );
    Ok(())
}

#[test]
fn spark_executions_are_attributed_by_sql_text_in_order() -> Result<(), BenchError> {
    let dir = tempfile::tempdir().map_err(|source| BenchError::Io {
        path: PathBuf::from("<tempdir>"),
        source,
    })?;
    let p1 = load_bank_sql(&queries_dir(), bank_query(1)?, BANK_BASE_DAYS)?;
    let p1_incr = load_bank_sql(&queries_dir(), bank_query(1)?, BANK_INCREMENTAL_DAY)?;
    let event = |id: i64, time: i64, desc: &str, plan: &str| {
        serde_json::json!({
            "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart",
            "executionId": id,
            "time": time,
            "description": desc,
            "physicalPlanDescription": plan,
        })
        .to_string()
    };
    let plan = "== Physical Plan ==\nBroadcastHashJoin [a#1], [b#2], Inner, BuildRight, false\n";
    // Two spark-sql sessions (applications) that both number executions from 0, in the
    // Spark 4 rolling layout eventlog_v2_<app>/events_1_<app>.
    let apps = [
        (
            "local-1",
            vec![
                event(0, 10, "SELECT '__RDL_BEGIN_1__'", ""),
                event(1, 20, &format!("{p1};"), plan),
            ],
        ),
        (
            "local-2",
            vec![
                event(0, 30, "SELECT '__RDL_BEGIN_1__'", ""),
                event(
                    1,
                    40,
                    &p1_incr,
                    "== Physical Plan ==\nSortMergeJoin [a#1], [b#2], Inner\n",
                ),
            ],
        ),
    ];
    for (app, lines) in &apps {
        let rolling = dir.path().join(format!("eventlog_v2_{app}"));
        fs::create_dir_all(&rolling).map_err(|source| BenchError::Io {
            path: rolling.clone(),
            source,
        })?;
        fs::write(rolling.join(format!("events_1_{app}")), lines.join("\n")).map_err(|source| {
            BenchError::Io {
                path: rolling.clone(),
                source,
            }
        })?;
    }
    let executions = parse_spark_event_dir(dir.path());
    assert_eq!(executions.len(), 4);
    let mut base = BankQueryRecord {
        day: "base".into(),
        query: "p01".into(),
        ..BankQueryRecord::default()
    };
    let mut incr = BankQueryRecord {
        day: "incremental".into(),
        query: "p01".into(),
        ..BankQueryRecord::default()
    };
    let n = attribute_spark_by_sql(&executions, &mut [&mut base, &mut incr], &queries_dir());
    assert_eq!(n, 2);
    assert_eq!(base.joins, "BroadcastHashJoin[Inner]×1");
    assert_eq!(incr.joins, "SortMergeJoin[Inner]×1");
    Ok(())
}

fn job_query(round: u32, qid: u8, status: &str, window: Option<(i64, i64)>) -> BankQueryRecord {
    BankQueryRecord {
        stack: "r".into(),
        config: "default".into(),
        scale: "10".into(),
        day: "base".into(),
        round,
        query: format!("p{qid:02}"),
        status: status.into(),
        wall_ms: window.map(|(s, e)| (e - s) as f64),
        start_epoch_ms: window.map(|(s, _)| s),
        end_epoch_ms: window.map(|(_, e)| e),
        ..BankQueryRecord::default()
    }
}

fn cpu_sample(ts: &str, container: &str, mem_bytes: u64, cpu_usec: u64) -> ResourceSample {
    ResourceSample {
        stack: "r".into(),
        scale: "10".into(),
        phase: "warm".into(),
        ts: ts.into(),
        container: container.into(),
        mem_bytes,
        cpu_usec,
    }
}

#[test]
fn job_spans_a_worker_restart_and_fails_with_the_killed_query() {
    // Round 1: P1 and P2 ran in the first worker; P3 was in flight when the cgroup killed the
    // worker (no wall time, ends when the parent noticed); a new worker ran P4 after a restart
    // gap. Only the post-restart part used to be counted as the job.
    let rows = [
        job_query(1, 1, "MATCH", Some((1_000, 3_000))),
        job_query(1, 2, "MATCH", Some((3_000, 4_000))),
        BankQueryRecord {
            wall_ms: None,
            ..job_query(1, 3, "FAIL", Some((4_000, 9_000)))
        },
        job_query(1, 4, "MATCH", Some((12_000, 13_500))),
    ];
    let refs: Vec<&BankQueryRecord> = rows.iter().collect();
    let samples = [
        cpu_sample("t1", "worker", 100, 1_000_000),
        cpu_sample("t2", "worker", 900, 4_000_000),
        // Restarted container: the cgroup counter starts again.
        cpu_sample("t3", "worker", 50, 500_000),
        cpu_sample("t4", "worker", 60, 2_500_000),
    ];
    let job = BankJobRecord::from_round(&refs, 4, "warm", &samples).expect("job");
    assert_eq!(job.status, JOB_FAIL);
    assert_eq!(job.failed_queries, "p03:FAIL");
    assert_eq!(job.job_wall_ms, Some(12_500.0));
    assert_eq!(job.query_wall_sum_ms, Some(4_500.0));
    assert_eq!((job.match_count, job.fail_count), (3, 1));
    assert_eq!(job.peak_mem_bytes, Some(900.0));
    // 3 s before the kill + 0.5 s up to the first sample of the new worker + 2 s after.
    assert_eq!(job.cpu_secs, Some(5.5));
}

#[test]
fn job_with_a_failed_or_missing_query_is_fail_and_complete_job_is_ok() {
    let ok_rows = [
        job_query(2, 1, "MATCH", Some((0, 1_000))),
        job_query(2, 2, "MATCH", Some((1_000, 2_500))),
    ];
    let refs: Vec<&BankQueryRecord> = ok_rows.iter().collect();
    let job = BankJobRecord::from_round(&refs, 2, "warm", &[]).expect("job");
    assert_eq!(job.status, JOB_OK);
    assert_eq!(job.failed_queries, "");
    assert_eq!(job.job_wall_ms, Some(2_500.0));
    assert_eq!(job.cpu_secs, None);

    // Partial failure: one query errored, one mismatched, one never ran.
    let rows = [
        job_query(3, 1, "MATCH", Some((0, 1_000))),
        job_query(3, 2, "FAIL", Some((1_000, 1_200))),
        job_query(3, 3, "MISMATCH", Some((1_200, 2_000))),
    ];
    let refs: Vec<&BankQueryRecord> = rows.iter().collect();
    let job = BankJobRecord::from_round(&refs, 4, "warm", &[]).expect("job");
    assert_eq!(job.status, JOB_FAIL);
    assert_eq!(job.failed_queries, "p02:FAIL;p03:MISMATCH;missing:1");
    assert_eq!(job.job_wall_ms, Some(2_000.0));

    // Records without timestamps (older code paths) fall back to the sum of wall times.
    let rows = [BankQueryRecord {
        start_epoch_ms: None,
        end_epoch_ms: None,
        ..job_query(4, 1, "MATCH", Some((0, 700)))
    }];
    let refs: Vec<&BankQueryRecord> = rows.iter().collect();
    let job = BankJobRecord::from_round(&refs, 1, "warm", &[]).expect("job");
    assert_eq!(job.job_wall_ms, Some(700.0));
    assert!(BankJobRecord::from_round(&[], 12, "warm", &[]).is_none());
}

#[test]
fn bank_session_options_reach_the_datafusion_config() -> Result<(), BenchError> {
    let ctx = SessionContext::new();
    let tuned = with_session_options(
        &ctx,
        &SessionOptions {
            target_partitions: Some(8),
            prefer_hash_join: Some(false),
        },
    )?;
    let state = tuned.state();
    assert_eq!(state.config().target_partitions(), 8);
    assert!(!state.config().options().optimizer.prefer_hash_join);
    // Empty options keep the session as it is.
    let same = with_session_options(&ctx, &SessionOptions::default())?;
    assert_eq!(
        same.state().config().target_partitions(),
        ctx.state().config().target_partitions()
    );
    assert!(
        with_session_options(
            &ctx,
            &SessionOptions {
                target_partitions: Some(0),
                prefer_hash_join: None,
            },
        )
        .is_err()
    );

    let dir = tempfile::tempdir().map_err(|source| BenchError::Io {
        path: PathBuf::from("<tempdir>"),
        source,
    })?;
    let spill = SpillConfig {
        memory_pool_bytes: 1 << 20,
        spill_dir: dir.path().join("spill").to_string_lossy().into_owned(),
        pool: MemoryPoolKind::Greedy,
    };
    let bounded = with_spill(&ctx, &spill)?;
    let pool = format!("{:?}", bounded.runtime_env().memory_pool);
    assert!(pool.contains("Greedy"), "{pool}");
    Ok(())
}
