//! Bank workload (T29) execution: seeding, the daily P&L job on R/M (DataFusion worker) and J
//! (Spark), the incremental day, per-query resource windows and Spark event-log attribution.

use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    time::{Duration, Instant},
};

use chrono::Utc;
use rdl_init::S3HealthPath;
use rdl_loader::{
    BANK_BASE_DAYS, BANK_DAILY_TABLES, BANK_INCREMENTAL_DAY, BANK_NAMESPACE, BANK_TABLES,
    BankParams, BankScale, BankTableReport, DEFAULT_BANK_SEED, Scale, WriteOptions,
};
use tokio::io::{AsyncBufReadExt, BufReader};

use super::{
    ComposeGuard, PreparedBench, PreparedRun, TableMetadataResponse, WarehousesResponse,
    WorkerContainerGuard, phase_label, run_rdl_init_steps, save_spark_raw_outputs,
    save_worker_raw_outputs,
};
use crate::{
    BenchError,
    adapter::from_spark_tsv,
    bank::{
        self, BankJobRecord, BankManifest, BankQueryRecord, MemoryPoolKind, QueryWindow,
        SeededTable, SessionOptions, SpillConfig, day_label, load_bank_sql, pnl_daily_count_sql,
        window_metrics,
    },
    compare::{Cell, OrderMode, QueryStatus, ResultSet, compare_results},
    manifest::{DataFusionObservation, DiagnosticEvent, RawOutputRecord},
    plan::{StackConfig, StackKind},
    profile::{JoinsMemoryPool, fraction_of_mb},
    sampler::{
        ContainerTarget, PhaseSamplingHandle, ResourceSample, ResourceSampler, SamplerKind,
        discover_container_by_name, read_cgroup_limits, sampler_kind_for,
    },
    spark::SparkSession,
    summary::QueryRecord,
    worker::{
        BankWorkerOptions, WorkerContainerSpec, WorkerEvent, WorkerRoundPlan, WorkerSchedule,
        remove_worker_container, spawn_worker_container, worker_container_name,
    },
};

/// Comma-separated `(stack/config)` targets to keep from the plan, e.g. `r/default,r/joins`.
pub(crate) const TARGETS_ENV: &str = "RDL_BENCH_TARGETS";
/// Bank only: comma-separated query ids to run in every round (screening runs). When set, the
/// incremental day is skipped because the job is not complete.
pub(crate) const BANK_QUERIES_ENV: &str = "RDL_BENCH_BANK_QUERIES";
/// Bank only: directory of saved comparison baselines (`answers/` of an earlier run).
pub(crate) const BANK_ANSWERS_ENV: &str = "RDL_BENCH_BANK_ANSWERS_DIR";

fn env_value(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

/// Parse `RDL_BENCH_BANK_QUERIES` (ids 1..=12, any order, deduplicated, job order kept).
pub(crate) fn parse_bank_queries(value: &str) -> Result<Vec<u8>, BenchError> {
    let mut ids = Vec::new();
    for part in value.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let id = part
            .trim_start_matches(['p', 'P'])
            .parse::<u8>()
            .ok()
            .filter(|id| (1..=12).contains(id))
            .ok_or_else(|| {
                BenchError::Config(format!("{BANK_QUERIES_ENV}: invalid bank query `{part}`"))
            })?;
        ids.push(id);
    }
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        return Err(BenchError::Config(format!("{BANK_QUERIES_ENV} is empty")));
    }
    Ok(ids)
}

/// Apply `RDL_BENCH_TARGETS` and (bank) `RDL_BENCH_BANK_QUERIES` to a generated plan. The plan
/// is generated first, so the stack order of the remaining runs is unchanged.
pub(crate) fn apply_run_filters(
    plan: &mut crate::plan::BenchPlan,
    workload: crate::workload::Workload,
) -> Result<(), BenchError> {
    if let Some(value) = env_value(TARGETS_ENV) {
        let wanted: Vec<String> = value
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        for name in &wanted {
            if !plan
                .runs
                .iter()
                .any(|r| &format!("{}/{}", r.stack, r.config) == name)
            {
                return Err(BenchError::Config(format!(
                    "{TARGETS_ENV}: `{name}` is not part of this benchmark selection"
                )));
            }
        }
        plan.runs
            .retain(|r| wanted.contains(&format!("{}/{}", r.stack, r.config)));
    }
    if let Some(value) = env_value(BANK_QUERIES_ENV) {
        if workload != crate::workload::Workload::Bank {
            return Err(BenchError::Config(format!(
                "{BANK_QUERIES_ENV} applies to the bank workload only"
            )));
        }
        let ids = parse_bank_queries(&value)?;
        for run in &mut plan.runs {
            for round in &mut run.round_queries {
                round.retain(|q| ids.contains(q));
            }
        }
    }
    Ok(())
}

/// Manifest note for the filters in effect (`None` for a normal run).
fn run_filters_note() -> Option<String> {
    let parts: Vec<String> = [TARGETS_ENV, BANK_QUERIES_ENV, BANK_ANSWERS_ENV]
        .iter()
        .filter_map(|k| env_value(k).map(|v| format!("{k}={v}")))
        .collect();
    (!parts.is_empty()).then(|| parts.join("; "))
}

/// One saved comparison baseline (`answers/sf<scale>-<day>-pNN.json`).
#[derive(serde::Serialize, serde::Deserialize)]
struct SavedAnswer {
    scale: String,
    day: u32,
    qid: u8,
    /// The run whose result became the baseline, e.g. `j/tuned/sf10`.
    source: String,
    result: ResultSet,
}

fn answers_file(scale: &str, day: u32, qid: u8) -> String {
    format!(
        "sf{}-{}-p{qid:02}.json",
        scale.replace('.', "_"),
        day_label(day)
    )
}

/// Write every comparison baseline of the run to `<output>/answers/`.
pub(super) fn save_answers(
    output_dir: &std::path::Path,
    baselines: &BTreeMap<(String, u32), BTreeMap<u8, ResultSet>>,
    state: &BankManifest,
) -> Result<(), BenchError> {
    let dir = output_dir.join("answers");
    for ((scale, day), by_qid) in baselines {
        for (qid, result) in by_qid {
            let source = state
                .baseline_sources
                .get(&format!("sf{scale}/{}/p{qid:02}", day_label(*day)))
                .cloned()
                .unwrap_or_default();
            let saved = SavedAnswer {
                scale: scale.clone(),
                day: *day,
                qid: *qid,
                source,
                result: result.clone(),
            };
            let path = dir.join(answers_file(scale, *day, *qid));
            let json = serde_json::to_vec(&saved).map_err(|e| BenchError::Json(e.to_string()))?;
            fs::create_dir_all(&dir)
                .and_then(|()| fs::write(&path, json))
                .map_err(|source| BenchError::Io { path, source })?;
        }
    }
    Ok(())
}

/// Load saved baselines so a run without the baseline stack still compares against it.
pub(super) fn load_answers(
    dir: &std::path::Path,
    baselines: &mut BTreeMap<(String, u32), BTreeMap<u8, ResultSet>>,
    state: &mut BankManifest,
) -> Result<usize, BenchError> {
    let entries = fs::read_dir(dir).map_err(|source| BenchError::Io {
        path: dir.to_path_buf(),
        source,
    })?;
    let mut loaded = 0usize;
    for entry in entries {
        let path = entry
            .map_err(|source| BenchError::Io {
                path: dir.to_path_buf(),
                source,
            })?
            .path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let bytes = fs::read(&path).map_err(|source| BenchError::Io {
            path: path.clone(),
            source,
        })?;
        let saved: SavedAnswer = serde_json::from_slice(&bytes)
            .map_err(|e| BenchError::Json(format!("{}: {e}", path.display())))?;
        state.baseline_sources.insert(
            format!(
                "sf{}/{}/p{:02}",
                saved.scale,
                day_label(saved.day),
                saved.qid
            ),
            format!("answers-dir:{}", saved.source),
        );
        baselines
            .entry((saved.scale, saved.day))
            .or_default()
            .insert(saved.qid, saved.result);
        loaded += 1;
    }
    if loaded == 0 {
        return Err(BenchError::Config(format!(
            "{BANK_ANSWERS_ENV}: no answers/*.json in {}",
            dir.display()
        )));
    }
    Ok(loaded)
}

/// Directory inside the Spark container holding JSON event logs (bank runs only).
const SPARK_EVENT_DIR: &str = "/tmp/rdl-spark-events";

/// Spark confs added to every Stack J session of a bank run so spill and the final AQE plans
/// can be read back from the event log.
pub(super) fn spark_event_log_confs() -> Vec<String> {
    vec![
        "spark.eventLog.enabled=true".into(),
        format!("spark.eventLog.dir=file://{SPARK_EVENT_DIR}"),
        "spark.eventLog.compress=false".into(),
    ]
}

impl From<&BankTableReport> for SeededTable {
    fn from(r: &BankTableReport) -> Self {
        Self {
            table: r.table.to_owned(),
            rows: r.rows,
            bytes: r.bytes,
            files: r.files,
        }
    }
}

pub(super) fn bank_params(scale: Scale) -> Result<BankParams, BenchError> {
    let bank_scale = match scale {
        Scale::Sf1 => BankScale::Sf1,
        Scale::Sf10 => BankScale::Sf10,
        other => {
            return Err(BenchError::Config(format!(
                "bank workload supports scales 1 and 10, not {other}"
            )));
        }
    };
    Ok(BankParams::for_scale(bank_scale, DEFAULT_BANK_SEED))
}

async fn write_bank(run: &PreparedRun) -> Result<Vec<SeededTable>, BenchError> {
    let params = bank_params(run.scale)?;
    let reports = rdl_loader::write_bank_with_progress(
        &run.config,
        &params,
        BANK_BASE_DAYS,
        BANK_NAMESPACE,
        WriteOptions::default(),
        |_| {},
    )
    .await?;
    Ok(reports.iter().map(SeededTable::from).collect())
}

/// Seed the bank dataset. R/M write directly; J follows the T13 recipe (temporary Lakekeeper,
/// the same rdl-loader writer, then `register_table` into Hive Metastore).
pub(super) async fn seed(
    prepared: &PreparedBench,
    run: &PreparedRun,
    guard: &ComposeGuard,
    extra_spark_confs: &[String],
) -> Result<Vec<SeededTable>, BenchError> {
    match run.scheduled.stack {
        StackKind::R | StackKind::M => write_bank(run).await,
        StackKind::J => {
            start_temp_lakekeeper(guard)?;
            type Written = (Vec<SeededTable>, Vec<(String, String)>);
            let written: Result<Written, BenchError> = async {
                run_rdl_init_steps(&run.config, &S3HealthPath::Minio).await?;
                let tables = write_bank(run).await?;
                let locations = metadata_locations(run, &BANK_TABLES).await?;
                Ok((tables, locations))
            }
            .await;
            stop_temp_lakekeeper(guard);
            let (tables, locations) = written?;
            let mut session = SparkSession::start(
                &prepared.repo_root,
                &run.compose_project,
                &run.env_path,
                &run.limits_path,
                StackConfig::Default,
                extra_spark_confs,
                Duration::from_secs(180),
            )
            .await?;
            let res = async {
                session
                    .execute(
                        &format!("CREATE NAMESPACE IF NOT EXISTS hms.{BANK_NAMESPACE}"),
                        Duration::from_secs(60),
                    )
                    .await?;
                register(&mut session, &locations, false).await
            }
            .await;
            session.close().await;
            res?;
            Ok(tables)
        }
    }
}

fn start_temp_lakekeeper(guard: &ComposeGuard) -> Result<(), BenchError> {
    guard.compose_with_profiles(
        &["seed"],
        &[
            "up",
            "-d",
            "--no-build",
            "--wait",
            "--wait-timeout",
            "120",
            "lakekeeper",
        ],
    )
}

fn stop_temp_lakekeeper(guard: &ComposeGuard) {
    let _ = guard.compose_with_profiles(&["seed"], &["stop", "lakekeeper"]);
    let _ =
        guard.compose_with_profiles(&["seed"], &["rm", "-f", "lakekeeper", "lakekeeper-migrate"]);
}

async fn metadata_locations(
    run: &PreparedRun,
    tables: &[&str],
) -> Result<Vec<(String, String)>, BenchError> {
    let base = run.config.lakekeeper_url.as_str().trim_end_matches('/');
    let get = |url: String| async move {
        run.config
            .http()
            .get(&url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|source| BenchError::Http {
                url: url.clone(),
                source,
            })
    };
    let warehouses: WarehousesResponse = get(format!("{base}/management/v1/warehouse"))
        .await?
        .json()
        .await
        .map_err(|source| BenchError::Http {
            url: format!("{base}/management/v1/warehouse"),
            source,
        })?;
    let wh_id = warehouses
        .warehouses
        .into_iter()
        .find(|w| w.name == run.config.warehouse)
        .map(|w| w.warehouse_id)
        .ok_or_else(|| BenchError::Config("temporary Lakekeeper warehouse not found".into()))?;
    let mut out = Vec::with_capacity(tables.len());
    for table in tables {
        let url = format!("{base}/catalog/v1/{wh_id}/namespaces/{BANK_NAMESPACE}/tables/{table}");
        let meta: TableMetadataResponse = get(url.clone())
            .await?
            .json()
            .await
            .map_err(|source| BenchError::Http { url, source })?;
        out.push(((*table).to_owned(), meta.metadata_location));
    }
    Ok(out)
}

/// Register (or, with `replace`, drop without purge and re-register) Iceberg metadata files in
/// Hive Metastore so Spark reads exactly the files rdl-loader wrote.
async fn register(
    session: &mut SparkSession,
    locations: &[(String, String)],
    replace: bool,
) -> Result<(), BenchError> {
    for (table, location) in locations {
        if replace {
            session
                .execute(
                    &format!("DROP TABLE IF EXISTS hms.{BANK_NAMESPACE}.{table}"),
                    Duration::from_secs(120),
                )
                .await?;
        }
        let escaped = location.replace('\'', "''");
        session
            .execute(
                &format!(
                    "CALL hms.system.register_table(table => 'hms.{BANK_NAMESPACE}.{table}', metadata_file => '{escaped}')"
                ),
                Duration::from_secs(120),
            )
            .await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------

/// Everything a bank run produces besides the TPC-H-format outputs.
#[derive(Default)]
pub(super) struct BankRunOutput {
    pub queries: Vec<BankQueryRecord>,
    pub jobs: Vec<BankJobRecord>,
    /// Results captured per ledger day for cross-engine comparison.
    pub captured: BTreeMap<u32, BTreeMap<u8, ResultSet>>,
    pub sampler_used: Option<SamplerKind>,
    pub observation: Option<DataFusionObservation>,
}

/// Mutable sinks shared with the TPC-H-format outputs of the run.
pub(super) struct MainSinks<'a> {
    pub queries: &'a mut Vec<QueryRecord>,
    pub resources: &'a mut Vec<ResourceSample>,
    pub round_samples: &'a mut Vec<Vec<ResourceSample>>,
    pub diagnostics: &'a mut Vec<DiagnosticEvent>,
    pub raw_outputs: &'a mut Vec<RawOutputRecord>,
}

/// Comparison state for one job (one ledger day).
struct Judge<'a> {
    expected: Option<&'a BTreeMap<u8, ResultSet>>,
    captured: BTreeMap<u8, ResultSet>,
    p1_rows: BTreeMap<u32, usize>,
}

impl Judge<'_> {
    fn judge(&mut self, round: u32, qid: u8, outcome: Result<ResultSet, String>) -> QueryStatus {
        let actual = match outcome {
            Ok(rs) => rs,
            Err(error) => return QueryStatus::Fail { error },
        };
        let Ok(query) = bank::bank_query(qid) else {
            return QueryStatus::Fail {
                error: format!("unknown bank query {qid}"),
            };
        };
        if query.writes {
            let delta = match actual.rows.first().and_then(|r| r.first()) {
                Some(Cell::Value(v)) => v.trim().parse::<usize>().ok(),
                _ => None,
            };
            return match (self.p1_rows.get(&round), delta) {
                (Some(&p1), Some(delta)) if p1 == delta => QueryStatus::Match,
                (Some(&p1), delta) => QueryStatus::Mismatch {
                    first_diff_row: 0,
                    expected: format!("{p1} rows written (P1 rows this round)"),
                    actual: format!("{delta:?} rows written"),
                },
                (None, _) => QueryStatus::Fail {
                    error: "cannot verify write-back: P1 did not return a result this round".into(),
                },
            };
        }
        let actual = bank::retype(actual, query);
        if qid == 1 {
            self.p1_rows.insert(round, actual.rows.len());
        }
        let expected = self
            .expected
            .and_then(|m| m.get(&qid))
            .or_else(|| self.captured.get(&qid))
            .cloned();
        match expected {
            Some(exp) => compare_results(&bank::retype(exp, query), &actual, OrderMode::Unordered),
            None => {
                self.captured.insert(qid, actual);
                QueryStatus::Match
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn record(
    run: &PreparedRun,
    day: u32,
    round: u32,
    qid: u8,
    status: &QueryStatus,
    wall_ms: Option<f64>,
    exec_ms: Option<f64>,
) -> BankQueryRecord {
    BankQueryRecord {
        stack: run.scheduled.stack.as_str().to_owned(),
        config: run.scheduled.config.as_str().to_owned(),
        scale: run.scheduled.scale.clone(),
        day: day_label(day).to_owned(),
        round,
        query: format!("p{qid:02}"),
        status: status.label().to_owned(),
        wall_ms,
        exec_ms,
        ..BankQueryRecord::default()
    }
}

fn diag(
    run: &PreparedRun,
    round: u32,
    query: &str,
    status: &str,
    detail: String,
) -> DiagnosticEvent {
    DiagnosticEvent {
        stack: run.scheduled.stack.as_str().to_owned(),
        config: run.scheduled.config.as_str().to_owned(),
        scale: run.scheduled.scale.clone(),
        round,
        query: query.to_owned(),
        status: status.to_owned(),
        detail,
    }
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

fn sample(sampler: &mut ResourceSampler, run: &PreparedRun, phase: &str) -> Vec<ResourceSample> {
    sampler
        .sample_once(run.scheduled.stack, &run.scheduled.scale, phase)
        .unwrap_or_default()
}

/// Attach per-query resource windows (peak, CPU, start/end time) to the query records.
fn attach_windows(
    out: &mut BankRunOutput,
    windows: &[(usize, QueryWindow)],
    samples: &[ResourceSample],
) {
    for (idx, window) in windows {
        let (peak, cpu) = window_metrics(window, samples);
        if let Some(rec) = out.queries.get_mut(*idx) {
            rec.peak_mem_delta_bytes = peak;
            rec.cpu_secs = cpu;
            rec.start_epoch_ms = Some(window.start_epoch_ms);
            rec.end_epoch_ms = Some(window.end_epoch_ms);
        }
    }
}

/// Add one job row per planned round from the query records added since `first_record`
/// (all worker processes of the round together) and the round's resource samples.
fn push_jobs(
    out: &mut BankRunOutput,
    first_record: usize,
    rounds: &[WorkerRoundPlan],
    samples: &BTreeMap<u32, Vec<ResourceSample>>,
) {
    let no_samples = Vec::new();
    for plan in rounds {
        let rows: Vec<&BankQueryRecord> = out.queries[first_record.min(out.queries.len())..]
            .iter()
            .filter(|r| r.round == plan.round)
            .collect();
        let job = BankJobRecord::from_round(
            &rows,
            plan.queries.len(),
            &plan.phase,
            samples.get(&plan.round).unwrap_or(&no_samples),
        );
        if let Some(job) = job {
            out.jobs.push(job);
        }
    }
}

fn job_rounds(run: &PreparedRun, day: u32) -> Vec<WorkerRoundPlan> {
    if day == BANK_INCREMENTAL_DAY {
        return vec![WorkerRoundPlan {
            round: 0,
            phase: phase_label(run.scheduled.config, "incr"),
            queries: (1..=12).collect(),
        }];
    }
    run.scheduled
        .round_queries
        .iter()
        .enumerate()
        .map(|(idx, qids)| WorkerRoundPlan {
            round: idx as u32,
            phase: phase_label(run.scheduled.config, if idx == 0 { "cold" } else { "warm" }),
            queries: qids.clone(),
        })
        .collect()
}

/// Run the base-day rounds and then the incremental day for one `(stack, config)`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_job_days<F>(
    prepared: &PreparedBench,
    run: &PreparedRun,
    guard: &ComposeGuard,
    targets: &[ContainerTarget],
    sampler_kind: SamplerKind,
    extra_spark_confs: &[String],
    baselines: &BTreeMap<(String, u32), BTreeMap<u8, ResultSet>>,
    main: &mut MainSinks<'_>,
    on_progress: &mut F,
) -> BankRunOutput
where
    F: FnMut(&str),
{
    let mut out = BankRunOutput {
        sampler_used: Some(sampler_kind),
        ..BankRunOutput::default()
    };
    let mut j_windows: Vec<(usize, i64, i64)> = Vec::new();
    // A screening run (`RDL_BENCH_BANK_QUERIES`) runs part of the job: no incremental day.
    let full_job = run
        .scheduled
        .round_queries
        .iter()
        .all(|q| q.len() == bank::BANK_QUERIES.len());
    let days: &[u32] = if full_job {
        &[BANK_BASE_DAYS, BANK_INCREMENTAL_DAY]
    } else {
        &[BANK_BASE_DAYS]
    };
    for &day in days {
        let expected = baselines.get(&(run.scheduled.scale.clone(), day));
        let mut judge = Judge {
            expected,
            captured: BTreeMap::new(),
            p1_rows: BTreeMap::new(),
        };
        let mut append_ms = None;
        let mut register_ms = None;
        if day == BANK_INCREMENTAL_DAY {
            on_progress(&format!(
                "  Incremental day: appending ledger day {day} and re-running the job..."
            ));
            match append_day(prepared, run, guard, day).await {
                Ok((append, register)) => {
                    append_ms = Some(append);
                    register_ms = register;
                }
                Err(err) => {
                    main.diagnostics
                        .push(diag(run, 0, "append_day91", "FAIL", err.to_string()));
                    break;
                }
            }
        }
        let first_job = out.jobs.len();
        match run.scheduled.stack {
            StackKind::R | StackKind::M => {
                datafusion_job(
                    prepared,
                    run,
                    targets,
                    day,
                    &mut judge,
                    &mut out,
                    main,
                    on_progress,
                )
                .await
            }
            StackKind::J => {
                spark_job(
                    prepared,
                    run,
                    targets,
                    sampler_kind,
                    extra_spark_confs,
                    day,
                    &mut judge,
                    &mut out,
                    &mut j_windows,
                    main,
                    on_progress,
                )
                .await
            }
        }
        if let Some(job) = out.jobs.get_mut(first_job) {
            job.append_ms = append_ms;
            job.register_ms = register_ms;
        }
        out.captured.insert(day, judge.captured);
    }
    if run.scheduled.stack == StackKind::J {
        attribute_spark_event_log(prepared, run, guard, &mut out, &j_windows, main);
    }
    out
}

/// Append the incremental day. Returns `(append_ms, register_ms)`; registration only on J.
async fn append_day(
    prepared: &PreparedBench,
    run: &PreparedRun,
    guard: &ComposeGuard,
    day: u32,
) -> Result<(f64, Option<f64>), BenchError> {
    let params = bank_params(run.scale)?;
    let append = || async {
        let t0 = Instant::now();
        rdl_loader::append_bank_day(
            &run.config,
            &params,
            BANK_NAMESPACE,
            day,
            WriteOptions::default(),
        )
        .await?;
        Ok::<f64, BenchError>(t0.elapsed().as_secs_f64() * 1_000.0)
    };
    match run.scheduled.stack {
        StackKind::R | StackKind::M => Ok((append().await?, None)),
        StackKind::J => {
            start_temp_lakekeeper(guard)?;
            let appended = async {
                let ms = append().await?;
                let locations = metadata_locations(run, &BANK_DAILY_TABLES).await?;
                Ok::<_, BenchError>((ms, locations))
            }
            .await;
            stop_temp_lakekeeper(guard);
            let (append_ms, locations) = appended?;
            let mut session = SparkSession::start(
                &prepared.repo_root,
                &run.compose_project,
                &run.env_path,
                &run.limits_path,
                StackConfig::Default,
                &spark_event_log_confs(),
                Duration::from_secs(180),
            )
            .await?;
            let t0 = Instant::now();
            let res = register(&mut session, &locations, true).await;
            let register_ms = t0.elapsed().as_secs_f64() * 1_000.0;
            session.close().await;
            res?;
            Ok((append_ms, Some(register_ms)))
        }
    }
}

// ---------------------------------------------------------------------------------------------
// DataFusion (R/M).

/// Memory pool and planner options of a DataFusion bank session: `r/spill` uses `[bank]`'s
/// spill settings, `r/joins` uses `[bank.joins]`, everything else runs DataFusion's defaults.
pub(super) fn datafusion_session(
    prepared: &PreparedBench,
    config: StackConfig,
    datafusion_memory_mb: u64,
) -> Result<(Option<SpillConfig>, SessionOptions), BenchError> {
    let settings = prepared
        .profile
        .bank
        .clone()
        .unwrap_or(crate::profile::BankSettings {
            spill_memory_fraction: 0.6,
            spill_dir: "/tmp/rdl-spill".into(),
            joins: None,
        });
    match config {
        StackConfig::Spill => Ok((
            Some(SpillConfig {
                memory_pool_bytes: settings.spill_pool_bytes(datafusion_memory_mb),
                spill_dir: settings.spill_dir,
                pool: MemoryPoolKind::Fair,
            }),
            SessionOptions::default(),
        )),
        StackConfig::Joins => {
            let joins = settings.joins.ok_or_else(|| {
                BenchError::Config("r/joins needs a [bank.joins] section in the profile".into())
            })?;
            let pool = match joins.memory_pool {
                JoinsMemoryPool::None => None,
                JoinsMemoryPool::Fair => Some(MemoryPoolKind::Fair),
                JoinsMemoryPool::Greedy => Some(MemoryPoolKind::Greedy),
            };
            let spill = pool.map(|pool| SpillConfig {
                memory_pool_bytes: fraction_of_mb(
                    datafusion_memory_mb,
                    joins.memory_fraction.unwrap_or(0.0),
                ),
                spill_dir: settings.spill_dir.clone(),
                pool,
            });
            Ok((
                spill,
                SessionOptions {
                    target_partitions: joins.target_partitions,
                    prefer_hash_join: joins.prefer_hash_join,
                },
            ))
        }
        StackConfig::Default | StackConfig::Tuned => Ok((None, SessionOptions::default())),
    }
}

#[allow(clippy::too_many_arguments)]
async fn datafusion_job<F>(
    prepared: &PreparedBench,
    run: &PreparedRun,
    compose_targets: &[ContainerTarget],
    day: u32,
    judge: &mut Judge<'_>,
    out: &mut BankRunOutput,
    main: &mut MainSinks<'_>,
    on_progress: &mut F,
) where
    F: FnMut(&str),
{
    let stack = run.scheduled.stack;
    let scale = run.scheduled.scale.clone();
    let base_day = day == BANK_BASE_DAYS;
    let container_name = worker_container_name(stack);
    let queries_root = prepared.repo_root.join("bench").join("queries");
    let (limit, image) = match (
        prepared.profile.limits.service_limit(stack, "datafusion"),
        prepared.locked_images.rdl_runtime_image(),
    ) {
        (Ok(l), Ok(i)) => (l, i),
        (Err(e), _) | (_, Err(e)) => {
            main.diagnostics
                .push(diag(run, 0, "worker_start", "FAIL", e.to_string()));
            return;
        }
    };
    let (spill, session) = match datafusion_session(prepared, run.scheduled.config, limit.memory_mb)
    {
        Ok(s) => s,
        Err(err) => {
            main.diagnostics
                .push(diag(run, 0, "worker_start", "FAIL", err.to_string()));
            return;
        }
    };

    let planned_rounds = job_rounds(run, day);
    let mut remaining = planned_rounds.clone();
    let day_first_record = out.queries.len();
    let mut round_samples: BTreeMap<u32, Vec<ResourceSample>> = BTreeMap::new();
    let read_timeout =
        Duration::from_secs(prepared.profile.query_timeout_secs) + Duration::from_secs(60);
    let interval = Duration::from_millis(prepared.profile.sample_interval_ms);

    while !remaining.is_empty() {
        let schedule = WorkerSchedule {
            rounds: remaining.clone(),
            bank: Some(BankWorkerOptions {
                as_of_day: day,
                spill: spill.clone(),
                session: session.clone(),
            }),
        };
        let _guard = WorkerContainerGuard::new(&container_name);
        let spec = WorkerContainerSpec {
            container_name: &container_name,
            runtime_image: image,
            rdl_binary_path: &prepared.rdl_binary_path,
            queries_root_dir: &queries_root,
            limit,
            config: &run.config,
            query_timeout_secs: prepared.profile.query_timeout_secs,
            queries_subdir: "bank",
        };
        let mut child = match spawn_worker_container(&spec, false, Some(&schedule)) {
            Ok(c) => c,
            Err(err) => {
                fail_remaining(run, day, &remaining, &err.to_string(), out, main, base_day);
                break;
            }
        };
        let Some(stdout) = child.stdout.take() else {
            fail_remaining(
                run,
                day,
                &remaining,
                "no worker stdout",
                out,
                main,
                base_day,
            );
            break;
        };
        let stderr_task = child.stderr.take().map(|stderr| {
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut lines = Vec::new();
                let mut buf = String::new();
                while let Ok(n) = reader.read_line(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    lines.push(buf.trim().to_owned());
                    buf.clear();
                }
                lines
            })
        });

        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let mut targets = compose_targets.to_vec();
        let mut explicit: Option<ResourceSampler> = None;
        let mut handle: Option<PhaseSamplingHandle> = None;
        let mut round_pos = 0usize;
        let mut query_pos = 0usize;
        let mut pending: Option<(u32, u8, Vec<ResourceSample>, i64)> = None;
        let mut windows: Vec<(usize, QueryWindow)> = Vec::new();
        let mut current_round: Option<u32> = None;
        let mut failure: Option<String> = None;

        loop {
            line.clear();
            match tokio::time::timeout(read_timeout, reader.read_line(&mut line)).await {
                Err(_) => {
                    failure = Some(format!(
                        "worker emitted no event for {}s",
                        read_timeout.as_secs()
                    ));
                    break;
                }
                Ok(Err(err)) => {
                    failure = Some(format!("worker stdout: {err}"));
                    break;
                }
                Ok(Ok(0)) => {
                    if round_pos < remaining.len() {
                        failure = Some("worker exited prematurely".into());
                    }
                    break;
                }
                Ok(Ok(_)) => {}
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let event: WorkerEvent = match serde_json::from_str(trimmed) {
                Ok(e) => e,
                Err(err) => {
                    failure = Some(format!("invalid worker event: {err}"));
                    break;
                }
            };
            match event {
                WorkerEvent::Ready {
                    target_partitions,
                    available_parallelism,
                    cgroup_cpu_max,
                    cgroup_memory_max,
                } => {
                    let mut cpu_max = cgroup_cpu_max;
                    let mut mem_max = cgroup_memory_max;
                    if let Ok(Some(worker)) =
                        discover_container_by_name(&container_name, "rdl-datafusion")
                    {
                        let (c, m) = read_cgroup_limits(&worker);
                        cpu_max = c.or(cpu_max);
                        mem_max = m.or(mem_max);
                        targets.push(worker);
                        targets.sort_by(|a, b| a.service.cmp(&b.service));
                    }
                    let kind = sampler_kind_for(&targets);
                    out.sampler_used = Some(kind);
                    explicit = Some(ResourceSampler::new(kind, targets.clone()));
                    on_progress(&format!(
                        "    Worker ready ({container_name}, day {day}{}{}): sampler={} target_partitions={target_partitions}",
                        spill
                            .as_ref()
                            .map(|s| format!(
                                ", {} pool {} MiB",
                                s.pool.as_str(),
                                s.memory_pool_bytes / 1_048_576
                            ))
                            .unwrap_or_default(),
                        session
                            .prefer_hash_join
                            .map(|p| format!(", prefer_hash_join={p}"))
                            .unwrap_or_default(),
                        kind.as_str()
                    ));
                    if out.observation.is_none() {
                        out.observation = Some(DataFusionObservation {
                            stack: stack.as_str().to_owned(),
                            scale: scale.clone(),
                            container_name: container_name.clone(),
                            configured_cpus: limit.cpus,
                            configured_memory_mb: limit.memory_mb,
                            observed_cpu_max: cpu_max,
                            observed_memory_max: mem_max,
                            target_partitions: Some(target_partitions),
                            available_parallelism: Some(available_parallelism),
                        });
                    }
                }
                WorkerEvent::RoundStart { round, phase } => {
                    on_progress(&format!("    Day {day} round {round} ({phase})..."));
                    let kind = sampler_kind_for(&targets);
                    handle = Some(PhaseSamplingHandle::start(
                        ResourceSampler::new(kind, targets.clone()),
                        stack,
                        scale.clone(),
                        phase.clone(),
                        interval,
                    ));
                    current_round = Some(round);
                    windows.clear();
                }
                WorkerEvent::QueryStart { round, qid } => {
                    let samples = explicit
                        .as_mut()
                        .map(|s| sample(s, run, "query"))
                        .unwrap_or_default();
                    pending = Some((round, qid, samples, now_ms()));
                }
                WorkerEvent::Query {
                    round,
                    qid,
                    plan_ms,
                    exec_ms,
                    wall_ms,
                    result_set,
                    error,
                } => {
                    let end = explicit
                        .as_mut()
                        .map(|s| sample(s, run, "query"))
                        .unwrap_or_default();
                    let outcome = match (error, result_set) {
                        (Some(e), _) => Err(e),
                        (None, Some(rs)) => Ok(rs),
                        (None, None) => Err("worker omitted result_set".into()),
                    };
                    let status = judge.judge(round, qid, outcome);
                    let name = format!("p{qid:02}");
                    if !status.is_match() {
                        save_worker_raw_outputs(
                            &prepared.output_dir,
                            stack,
                            run.scheduled.config,
                            &scale,
                            round,
                            &format!("{}-{name}", day_label(day)),
                            status.label(),
                            Some(trimmed),
                            &[],
                            main.raw_outputs,
                        );
                        main.diagnostics.push(diag(
                            run,
                            round,
                            &format!("{}:{name}", day_label(day)),
                            status.label(),
                            status.to_string(),
                        ));
                    }
                    if base_day {
                        main.queries.push(QueryRecord {
                            stack: stack.as_str().to_owned(),
                            config: run.scheduled.config.as_str().to_owned(),
                            scale: scale.clone(),
                            round,
                            query: name,
                            status: status.label().to_owned(),
                            plan_ms,
                            exec_ms,
                            wall_ms: Some(wall_ms),
                        });
                    }
                    let idx = out.queries.len();
                    out.queries.push(record(
                        run,
                        day,
                        round,
                        qid,
                        &status,
                        Some(wall_ms),
                        exec_ms,
                    ));
                    if let Some((r, q, start, start_ms)) = pending.take()
                        && r == round
                        && q == qid
                    {
                        windows.push((
                            idx,
                            QueryWindow {
                                round,
                                qid,
                                start_epoch_ms: start_ms,
                                end_epoch_ms: now_ms(),
                                start,
                                end,
                            },
                        ));
                    }
                    query_pos += 1;
                }
                WorkerEvent::QueryPlan { round, qid, plan } => {
                    save_plan(prepared, run, day, round, qid, "plan", &plan, main);
                }
                WorkerEvent::QueryMetrics {
                    round,
                    qid,
                    spill_count,
                    spilled_bytes,
                    joins,
                    analyzed_plan,
                } => {
                    if let Some(text) = analyzed_plan {
                        save_plan(prepared, run, day, round, qid, "analyze", &text, main);
                    }
                    let name = format!("p{qid:02}");
                    if let Some(rec) = out
                        .queries
                        .iter_mut()
                        .rev()
                        .find(|r| r.round == round && r.query == name)
                    {
                        rec.spill_count = Some(spill_count);
                        rec.spilled_bytes = Some(spilled_bytes);
                        rec.joins = joins;
                    }
                }
                WorkerEvent::RoundEnd { round } => {
                    if let Some(h) = handle.take() {
                        let samples = h.stop().await;
                        attach_windows(out, &windows, &samples);
                        round_samples
                            .entry(round)
                            .or_default()
                            .extend(samples.iter().cloned());
                        main.resources.extend(samples.iter().cloned());
                        if base_day {
                            main.round_samples.push(samples);
                        }
                    }
                    windows.clear();
                    round_pos += 1;
                    query_pos = 0;
                }
            }
        }

        // When the worker died, this is when its in-flight query ended.
        let failed_at_ms = now_ms();
        if let Some(h) = handle.take() {
            let samples = h.stop().await;
            attach_windows(out, &windows, &samples);
            if let Some(round) = current_round {
                round_samples
                    .entry(round)
                    .or_default()
                    .extend(samples.iter().cloned());
            }
            main.resources.extend(samples.iter().cloned());
            if base_day {
                main.round_samples.push(samples);
            }
        }
        let exit = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .ok()
            .and_then(Result::ok);
        remove_worker_container(&container_name);
        let stderr = match stderr_task {
            Some(task) => tokio::time::timeout(Duration::from_secs(3), task)
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default(),
            None => Vec::new(),
        };
        let Some(reason) = failure else { break };
        let exit_note = match exit.and_then(|s| s.code()) {
            Some(137) => "exit code 137 (SIGKILL / cgroup OOM killed)".to_owned(),
            Some(code) => format!("exit code {code}"),
            None => "terminated by signal".to_owned(),
        };
        let tail = stderr[stderr.len().saturating_sub(5)..].join(" | ");
        let reason = format!("{reason} ({exit_note}; stderr: {tail})");
        // Record FAIL for the in-flight query (no retry), then continue after it.
        if round_pos >= remaining.len() || query_pos >= remaining[round_pos].queries.len() {
            break;
        }
        let failed_round = remaining[round_pos].round;
        let failed_qid = remaining[round_pos].queries[query_pos];
        let name = format!("p{failed_qid:02}");
        save_worker_raw_outputs(
            &prepared.output_dir,
            stack,
            run.scheduled.config,
            &scale,
            failed_round,
            &format!("{}-{name}", day_label(day)),
            "FAIL",
            None,
            &stderr,
            main.raw_outputs,
        );
        main.diagnostics.push(diag(
            run,
            failed_round,
            &format!("{}:{name}", day_label(day)),
            "FAIL",
            reason.clone(),
        ));
        if base_day {
            main.queries.push(QueryRecord {
                stack: stack.as_str().to_owned(),
                config: run.scheduled.config.as_str().to_owned(),
                scale: scale.clone(),
                round: failed_round,
                query: name,
                status: "FAIL".into(),
                plan_ms: None,
                exec_ms: None,
                wall_ms: None,
            });
        }
        let status = QueryStatus::Fail { error: reason };
        let mut failed_record = record(run, day, failed_round, failed_qid, &status, None, None);
        if let Some((r, q, _, start_ms)) = pending.take()
            && r == failed_round
            && q == failed_qid
        {
            failed_record.start_epoch_ms = Some(start_ms);
            failed_record.end_epoch_ms = Some(failed_at_ms);
        }
        out.queries.push(failed_record);
        let mut next = Vec::new();
        let tail_queries = &remaining[round_pos].queries[query_pos + 1..];
        if !tail_queries.is_empty() {
            next.push(WorkerRoundPlan {
                round: failed_round,
                phase: remaining[round_pos].phase.clone(),
                queries: tail_queries.to_vec(),
            });
        }
        next.extend_from_slice(&remaining[round_pos + 1..]);
        remaining = next;
    }
    push_jobs(out, day_first_record, &planned_rounds, &round_samples);
}

/// Save a DataFusion plan as `plans/<stack>-<config>-sf<scale>-<day>-r<round>-pNN.<kind>.txt`
/// (`plan` = statistics before execution, `analyze` = executed plan with metrics).
#[allow(clippy::too_many_arguments)]
fn save_plan(
    prepared: &PreparedBench,
    run: &PreparedRun,
    day: u32,
    round: u32,
    qid: u8,
    kind: &str,
    text: &str,
    main: &mut MainSinks<'_>,
) {
    let dir = prepared.output_dir.join("plans");
    let file = dir.join(format!(
        "{}-{}-sf{}-{}-r{round}-p{qid:02}.{kind}.txt",
        run.scheduled.stack,
        run.scheduled.config,
        run.scheduled.scale.replace('.', "_"),
        day_label(day),
    ));
    let written = fs::create_dir_all(&dir).and_then(|()| fs::write(&file, text));
    if let Err(err) = written {
        main.diagnostics.push(diag(
            run,
            round,
            &format!("p{qid:02}"),
            "WARN",
            format!("could not save {kind} plan to {}: {err}", file.display()),
        ));
    }
}

#[allow(clippy::too_many_arguments)]
fn fail_remaining(
    run: &PreparedRun,
    day: u32,
    rounds: &[WorkerRoundPlan],
    reason: &str,
    out: &mut BankRunOutput,
    main: &mut MainSinks<'_>,
    base_day: bool,
) {
    main.diagnostics
        .push(diag(run, 0, "worker_start", "FAIL", reason.to_owned()));
    let status = QueryStatus::Fail {
        error: reason.to_owned(),
    };
    for r in rounds {
        for &qid in &r.queries {
            if base_day {
                main.queries.push(QueryRecord {
                    stack: run.scheduled.stack.as_str().to_owned(),
                    config: run.scheduled.config.as_str().to_owned(),
                    scale: run.scheduled.scale.clone(),
                    round: r.round,
                    query: format!("p{qid:02}"),
                    status: "FAIL".into(),
                    plan_ms: None,
                    exec_ms: None,
                    wall_ms: None,
                });
            }
            out.queries
                .push(record(run, day, r.round, qid, &status, None, None));
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Spark (J).

fn spark_count(tsv: &str) -> Option<i64> {
    tsv.lines().next()?.trim().parse().ok()
}

fn spark_session_broken(detail: &str) -> bool {
    [
        "timed out",
        "exited unexpectedly",
        "failed writing",
        "failed reading",
        "missing BEGIN",
        "missing END",
        "OutOfMemoryError",
    ]
    .iter()
    .any(|needle| detail.contains(needle))
}

#[allow(clippy::too_many_arguments)]
async fn spark_job<F>(
    prepared: &PreparedBench,
    run: &PreparedRun,
    targets: &[ContainerTarget],
    sampler_kind: SamplerKind,
    extra_spark_confs: &[String],
    day: u32,
    judge: &mut Judge<'_>,
    out: &mut BankRunOutput,
    j_windows: &mut Vec<(usize, i64, i64)>,
    main: &mut MainSinks<'_>,
    on_progress: &mut F,
) where
    F: FnMut(&str),
{
    let stack = run.scheduled.stack;
    let config = run.scheduled.config;
    let scale = run.scheduled.scale.clone();
    let base_day = day == BANK_BASE_DAYS;
    let queries_dir = prepared
        .repo_root
        .join("bench")
        .join("queries")
        .join("bank");
    let timeout = Duration::from_secs(prepared.profile.query_timeout_secs);
    let interval = Duration::from_millis(prepared.profile.sample_interval_ms);
    let mut explicit = ResourceSampler::new(sampler_kind, targets.to_vec());
    let mut session: Option<SparkSession> = None;

    for plan in job_rounds(run, day) {
        on_progress(&format!(
            "    Day {day} round {} ({})...",
            plan.round, plan.phase
        ));
        let handle = PhaseSamplingHandle::start(
            ResourceSampler::new(sampler_kind, targets.to_vec()),
            stack,
            scale.clone(),
            plan.phase.clone(),
            interval,
        );
        let first_record = out.queries.len();
        let mut windows: Vec<(usize, QueryWindow)> = Vec::new();
        for &qid in &plan.queries {
            if session.is_none() {
                let started = SparkSession::start(
                    &prepared.repo_root,
                    &run.compose_project,
                    &run.env_path,
                    &run.limits_path,
                    config,
                    extra_spark_confs,
                    Duration::from_secs(180),
                )
                .await;
                // `USE` gives the CLI prompt a database name (`spark-sql (bank)>`); the framed
                // output parser only recognises echoed prompts that carry one.
                let started = match started {
                    Ok(mut s) => match s
                        .execute(
                            &format!("USE hms.{BANK_NAMESPACE}"),
                            Duration::from_secs(60),
                        )
                        .await
                    {
                        Ok(_) => Ok(s),
                        Err(err) => {
                            s.close().await;
                            Err(err)
                        }
                    },
                    Err(err) => Err(err),
                };
                match started {
                    Ok(s) => {
                        if base_day {
                            main.queries.push(QueryRecord {
                                stack: stack.as_str().to_owned(),
                                config: config.as_str().to_owned(),
                                scale: scale.clone(),
                                round: plan.round,
                                query: "session_start".into(),
                                status: "OK".into(),
                                plan_ms: None,
                                exec_ms: Some(s.session_start_ms),
                                wall_ms: Some(s.session_start_ms),
                            });
                        }
                        session = Some(s);
                    }
                    Err(err) => {
                        main.diagnostics.push(diag(
                            run,
                            plan.round,
                            "session_start",
                            "FAIL",
                            err.to_string(),
                        ));
                    }
                }
            }
            let name = format!("p{qid:02}");
            let Some(s) = session.as_mut() else {
                let status = QueryStatus::Fail {
                    error: "Spark session unavailable".into(),
                };
                if base_day {
                    main.queries.push(QueryRecord {
                        stack: stack.as_str().to_owned(),
                        config: config.as_str().to_owned(),
                        scale: scale.clone(),
                        round: plan.round,
                        query: name,
                        status: "FAIL".into(),
                        plan_ms: None,
                        exec_ms: None,
                        wall_ms: None,
                    });
                }
                out.queries
                    .push(record(run, day, plan.round, qid, &status, None, None));
                continue;
            };
            let query = match bank::bank_query(qid) {
                Ok(q) => q,
                Err(_) => continue,
            };
            let sql = match load_bank_sql(&queries_dir, query, day) {
                Ok(sql) => sql,
                Err(err) => {
                    main.diagnostics
                        .push(diag(run, plan.round, &name, "FAIL", err.to_string()));
                    continue;
                }
            };
            let before = if query.writes {
                match s.execute(&pnl_daily_count_sql(day), timeout).await {
                    Ok(o) => spark_count(&o.tsv),
                    Err(_) => None,
                }
            } else {
                None
            };
            let start = sample(&mut explicit, run, "query");
            let start_ms = now_ms();
            let result = s.execute(&sql, timeout).await;
            let end_ms = now_ms();
            let end = sample(&mut explicit, run, "query");
            let mut broken = false;
            let (outcome, wall_ms, exec_ms) = match result {
                Err(err) => {
                    let detail = err.to_string();
                    broken = spark_session_broken(&detail);
                    (Err(detail), None, None)
                }
                Ok(o) => {
                    let outcome = if query.writes {
                        let after = match s.execute(&pnl_daily_count_sql(day), timeout).await {
                            Ok(c) => spark_count(&c.tsv),
                            Err(_) => None,
                        };
                        match (before, after) {
                            (Some(b), Some(a)) => Ok(ResultSet::new(
                                vec![crate::compare::ColumnType::Integer],
                                vec![vec![Cell::Value((a - b).to_string())]],
                            )),
                            _ => Err("could not count bank.pnl_daily around the insert".into()),
                        }
                    } else {
                        from_spark_tsv(&o.tsv, query.columns, false).map_err(|e| e.to_string())
                    };
                    (outcome, Some(o.wall_ms), Some(o.exec_ms))
                }
            };
            let status = judge.judge(plan.round, qid, outcome);
            if !status.is_match() {
                save_spark_raw_outputs(
                    &prepared.output_dir,
                    stack,
                    config,
                    &scale,
                    plan.round,
                    &format!("{}-{name}", day_label(day)),
                    status.label(),
                    s.last_raw_stdout(),
                    s.last_raw_stderr(),
                    main.raw_outputs,
                );
                main.diagnostics.push(diag(
                    run,
                    plan.round,
                    &format!("{}:{name}", day_label(day)),
                    status.label(),
                    status.to_string(),
                ));
            }
            if base_day {
                main.queries.push(QueryRecord {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale.clone(),
                    round: plan.round,
                    query: name,
                    status: status.label().to_owned(),
                    plan_ms: None,
                    exec_ms,
                    wall_ms,
                });
            }
            let idx = out.queries.len();
            out.queries
                .push(record(run, day, plan.round, qid, &status, wall_ms, exec_ms));
            j_windows.push((idx, start_ms, end_ms));
            windows.push((
                idx,
                QueryWindow {
                    round: plan.round,
                    qid,
                    start_epoch_ms: start_ms,
                    end_epoch_ms: end_ms,
                    start,
                    end,
                },
            ));
            if broken && let Some(b) = session.take() {
                b.close().await;
            }
        }
        let samples = handle.stop().await;
        attach_windows(out, &windows, &samples);
        push_jobs(
            out,
            first_record,
            std::slice::from_ref(&plan),
            &BTreeMap::from([(plan.round, samples.clone())]),
        );
        main.resources.extend(samples.iter().cloned());
        if base_day {
            main.round_samples.push(samples);
        }
    }
    if let Some(s) = session {
        s.close().await;
    }
}

/// Copy the Spark event logs out of the container, keep them with the results and attribute
/// spill bytes and the final join operators to each timed query.
fn attribute_spark_event_log(
    prepared: &PreparedBench,
    run: &PreparedRun,
    guard: &ComposeGuard,
    out: &mut BankRunOutput,
    windows: &[(usize, i64, i64)],
    main: &mut MainSinks<'_>,
) {
    let dest: PathBuf = prepared.output_dir.join("spark-events").join(format!(
        "{}-{}-sf{}",
        run.scheduled.stack,
        run.scheduled.config,
        run.scheduled.scale.replace('.', "_")
    ));
    let _ = fs::create_dir_all(&dest);
    let dest_arg = dest.to_string_lossy().to_string();
    let src = format!("spark:{SPARK_EVENT_DIR}/.");
    if let Err(err) = guard.compose(&["cp", &src, &dest_arg]) {
        main.diagnostics
            .push(diag(run, 0, "spark_event_log", "NOTE", err.to_string()));
        return;
    }
    // Spark 4 writes rolling logs (`eventlog_v2_<app>/events_<n>_<app>`).
    let executions = bank::parse_spark_event_dir(&dest);
    let queries_dir = prepared
        .repo_root
        .join("bench")
        .join("queries")
        .join("bank");
    let mut idxs: Vec<usize> = windows.iter().map(|&(idx, _, _)| idx).collect();
    idxs.sort_unstable();
    let mut records: Vec<&mut BankQueryRecord> = out
        .queries
        .iter_mut()
        .enumerate()
        .filter(|(i, _)| idxs.binary_search(i).is_ok())
        .map(|(_, r)| r)
        .collect();
    let attributed = bank::attribute_spark_by_sql(&executions, &mut records, &queries_dir);
    if attributed < records.len() {
        main.diagnostics.push(diag(
            run,
            0,
            "spark_event_log",
            "NOTE",
            format!(
                "attributed {attributed} of {} timed queries to Spark executions",
                records.len()
            ),
        ));
    }
}

/// Ensure the event-log directory exists before the first Spark session of a bank run.
pub(super) fn prepare_spark_event_dir(guard: &ComposeGuard) -> Result<(), BenchError> {
    guard.compose(&["exec", "-T", "spark", "mkdir", "-p", SPARK_EVENT_DIR])
}

impl BankManifest {
    pub(super) fn new(prepared: &PreparedBench) -> Self {
        let spill = prepared
            .profile
            .bank
            .as_ref()
            .map(|b| {
                format!(
                    "r/spill: FairSpillPool = {} x [limits.stacks.r.datafusion].memory_mb, spill dir {} inside the worker container; r/joins: {}; r/default, m/default have no memory pool (unbounded, cgroup-limited) and DataFusion's default planner options",
                    b.spill_memory_fraction,
                    b.spill_dir,
                    b.joins
                        .as_ref()
                        .map_or_else(|| "no [bank.joins] section".to_owned(), |j| j.describe()),
                )
            })
            .unwrap_or_else(|| "no [bank] profile section".into());
        let run_filters = run_filters_note();
        Self {
            generator_seed: DEFAULT_BANK_SEED,
            base_as_of: bank::AsOfDates::for_day(BANK_BASE_DAYS).as_of,
            incremental_as_of: bank::AsOfDates::for_day(BANK_INCREMENTAL_DAY).as_of,
            job: "one daily job = P1..P12 in fixed order; 1 cold + warm_rounds warm rounds on the base day, then 1 incremental-day job".into(),
            p8_write_path: "R/M: INSERT INTO through iceberg-datafusion 0.11 IcebergTableProvider::insert_into (append); J: Spark INSERT INTO via Iceberg SparkCatalog. Verified by counting bank.pnl_daily rows for the as-of date before/after (not timed).".into(),
            incremental_day: "day 91 (2026-04-01) appended to gl_entry, account_balance, fx_rate, ftp_rate with rdl_loader::append_bank_day (fast append). J: same writer through the temporary Lakekeeper, then DROP TABLE (no purge) + register_table of the new metadata.json in HMS. The job then runs once in a fresh worker container / spark-sql session with date literals rebased to day 91.".into(),
            spill,
            run_filters,
            spark_instrumentation: "Stack J bank sessions run with spark.eventLog.enabled=true (uncompressed) to read Disk/Memory Bytes Spilled and final AQE plans; logs kept under spark-events/.".into(),
            comparison: "No reference answers: the first successful result of each query (per scale and day) becomes the baseline; every other stack/config is compared row by row after sorting, DECIMAL columns exactly, variance_ratio (DOUBLE) with the default tolerance. P8 is checked by row count.".into(),
            ..Self::default()
        }
    }

    pub(super) fn absorb(
        &mut self,
        run: &PreparedRun,
        out: &BankRunOutput,
        seeded: &[SeededTable],
        baselines: &mut BTreeMap<(String, u32), BTreeMap<u8, ResultSet>>,
    ) {
        let key = format!(
            "{}/{}/sf{}",
            run.scheduled.stack, run.scheduled.config, run.scheduled.scale
        );
        if !seeded.is_empty() {
            self.seeded_tables.insert(key.clone(), seeded.to_vec());
        }
        for (day, captured) in &out.captured {
            let entry = baselines
                .entry((run.scheduled.scale.clone(), *day))
                .or_default();
            for (qid, rs) in captured {
                if !entry.contains_key(qid) {
                    entry.insert(*qid, rs.clone());
                    self.baseline_sources.insert(
                        format!("sf{}/{}/p{qid:02}", run.scheduled.scale, day_label(*day)),
                        key.clone(),
                    );
                }
            }
        }
        self.queries.extend(out.queries.iter().cloned());
        self.jobs.extend(out.jobs.iter().cloned());
    }
}

#[cfg(test)]
mod filter_tests {
    use super::*;

    #[test]
    fn bank_query_subset_parses_and_rejects_bad_ids() -> Result<(), BenchError> {
        assert_eq!(parse_bank_queries("12, p2,9,P09")?, vec![2, 9, 12]);
        assert!(parse_bank_queries("0").is_err());
        assert!(parse_bank_queries("13").is_err());
        assert!(parse_bank_queries("x").is_err());
        assert!(parse_bank_queries(" , ").is_err());
        Ok(())
    }
}
