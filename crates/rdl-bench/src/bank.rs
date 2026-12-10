//! T29 bank daily P&L workload: query metadata, as-of date handling, per-query metrics
//! (DataFusion plan metrics, Spark event logs, cgroup samples) and the extra CSV outputs.

use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::Path,
    sync::Arc,
    time::Instant,
};

use datafusion::{
    arrow::record_batch::RecordBatch,
    execution::{
        memory_pool::{FairSpillPool, GreedyMemoryPool, MemoryPool},
        runtime_env::RuntimeEnvBuilder,
        session_state::SessionStateBuilder,
    },
    physical_plan::{ExecutionPlan, collect, display::DisplayableExecutionPlan, displayable},
    prelude::SessionContext,
};
use rdl_loader::{BANK_BASE_DAYS, BANK_INCREMENTAL_DAY, bank::bank_date};
use serde::{Deserialize, Serialize};

use crate::{
    BenchError,
    compare::{ColumnType, ResultSet},
    sampler::ResourceSample,
};

use ColumnType::{Date, Decimal, Integer, Numeric, Text};

/// Metadata for one bank P&L job step.
#[derive(Clone, Copy, Debug)]
pub struct BankQuery {
    pub id: u8,
    pub name: &'static str,
    pub label: &'static str,
    pub sql_filename: &'static str,
    /// Result column types used for exact cross-engine comparison.
    pub columns: &'static [ColumnType],
    /// P8 writes to Iceberg instead of returning rows.
    pub writes: bool,
    /// Join types used by the query (documentation, report tables).
    pub join_types: &'static str,
}

pub const BANK_QUERIES: [BankQuery; 12] = [
    BankQuery {
        id: 1,
        name: "p01",
        label: "P1",
        sql_filename: "p01.sql",
        columns: &[Integer, Integer, Text, Decimal, Integer],
        writes: false,
        join_types: "inner ×3",
    },
    BankQuery {
        id: 2,
        name: "p02",
        label: "P2",
        sql_filename: "p02.sql",
        columns: &[Integer, Decimal, Decimal],
        writes: false,
        join_types: "inner, semi (IN)",
    },
    BankQuery {
        id: 3,
        name: "p03",
        label: "P3",
        sql_filename: "p03.sql",
        columns: &[Integer, Text, Decimal, Decimal, Decimal],
        writes: false,
        join_types: "inner ×3",
    },
    BankQuery {
        id: 4,
        name: "p04",
        label: "P4",
        sql_filename: "p04.sql",
        columns: &[Integer, Integer, Decimal, Decimal, Decimal, Numeric],
        writes: false,
        join_types: "inner ×3",
    },
    BankQuery {
        id: 5,
        name: "p05",
        label: "P5",
        sql_filename: "p05.sql",
        columns: &[Integer, Date, Decimal, Decimal, Decimal, Decimal],
        writes: false,
        join_types: "inner ×2, window LAG",
    },
    BankQuery {
        id: 6,
        name: "p06",
        label: "P6",
        sql_filename: "p06.sql",
        columns: &[Integer, Integer, Decimal, Integer],
        writes: false,
        join_types: "inner ×3, window RANK",
    },
    BankQuery {
        id: 7,
        name: "p07",
        label: "P7",
        sql_filename: "p07.sql",
        columns: &[Integer, Date, Integer, Decimal, Decimal, Decimal],
        writes: false,
        join_types: "none (aggregate + HAVING)",
    },
    BankQuery {
        id: 8,
        name: "p08",
        label: "P8",
        sql_filename: "p08.sql",
        columns: &[Integer],
        writes: true,
        join_types: "inner ×3, INSERT INTO Iceberg",
    },
    BankQuery {
        id: 9,
        name: "p09",
        label: "P9",
        sql_filename: "p09.sql",
        columns: &[Integer, Text, Decimal, Decimal, Decimal, Integer],
        writes: false,
        join_types: "big⨝big (account_balance⨝account⨝ftp_rate), inner ×6, LEFT",
    },
    BankQuery {
        id: 10,
        name: "p10",
        label: "P10",
        sql_filename: "p10.sql",
        columns: &[Integer, Integer, Decimal, Decimal, Integer, Decimal],
        writes: false,
        join_types: "one-to-many (cost lines⨝allocation_rule), RIGHT, LEFT, inner ×2",
    },
    BankQuery {
        id: 11,
        name: "p11",
        label: "P11",
        sql_filename: "p11.sql",
        columns: &[Text, Integer, Integer, Decimal, Integer],
        writes: false,
        join_types: "LEFT … IS NULL (anti), EXISTS (semi), NOT EXISTS (anti), inner ×2",
    },
    BankQuery {
        id: 12,
        name: "p12",
        label: "P12",
        sql_filename: "p12.sql",
        columns: &[Integer, Integer, Integer, Decimal, Decimal, Text],
        writes: false,
        join_types: "FULL OUTER, inner ×2",
    },
];

/// Report order: the join-heavy steps first.
pub const BANK_REPORT_ORDER: [u8; 12] = [9, 10, 11, 12, 1, 2, 3, 4, 5, 6, 7, 8];

pub fn bank_query(id: u8) -> Result<&'static BankQuery, BenchError> {
    if (1..=12).contains(&id) {
        Ok(&BANK_QUERIES[usize::from(id - 1)])
    } else {
        Err(BenchError::Config(format!(
            "unknown bank query id {id} (expected 1..=12)"
        )))
    }
}

// ---------------------------------------------------------------------------------------------
// As-of dates.

/// Date literals a bank query may use, derived from the as-of ledger day.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AsOfDates {
    pub as_of: String,
    pub month_start: String,
    pub year_start: String,
    /// `as_of - 29 days`: the 30-day window used by P5 and P9.
    pub window_start: String,
}

/// Civil date `YYYY-MM-DD` for days since the Unix epoch.
pub fn iso_date(days: i32) -> String {
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

impl AsOfDates {
    pub fn for_day(day: u32) -> Self {
        let as_of = bank_date(day);
        let iso = iso_date(as_of);
        let month_start = format!("{}-01", &iso[..7]);
        let year_start = format!("{}-01-01", &iso[..4]);
        Self {
            as_of: iso,
            month_start,
            year_start,
            window_start: iso_date(as_of - 29),
        }
    }

    fn literal_map(&self, to: &Self) -> BTreeMap<String, String> {
        BTreeMap::from([
            (self.as_of.clone(), to.as_of.clone()),
            (self.month_start.clone(), to.month_start.clone()),
            (self.year_start.clone(), to.year_start.clone()),
            (self.window_start.clone(), to.window_start.clone()),
        ])
    }
}

/// Rewrite every `DATE 'YYYY-MM-DD'` literal of a query written for the base day (day 90) so
/// it describes `day`, in a single pass (no chained replacements). Unknown literals are an
/// error so a query can never silently keep a stale date.
pub fn rebase_date_literals(sql: &str, day: u32) -> Result<String, BenchError> {
    if day == BANK_BASE_DAYS {
        return Ok(sql.to_owned());
    }
    let map = AsOfDates::for_day(BANK_BASE_DAYS).literal_map(&AsOfDates::for_day(day));
    let marker = "DATE '";
    let mut out = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some(pos) = rest.find(marker) {
        let (head, tail) = rest.split_at(pos + marker.len());
        out.push_str(head);
        let literal = tail
            .get(..10)
            .ok_or_else(|| BenchError::Config("truncated DATE literal in bank query".to_owned()))?;
        let replacement = map.get(literal).ok_or_else(|| {
            BenchError::Config(format!(
                "bank query uses DATE '{literal}', which is not one of the as-of dates"
            ))
        })?;
        out.push_str(replacement);
        rest = &tail[10..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Read a bank query and rebase it to `day`.
pub fn load_bank_sql(
    queries_dir: &Path,
    query: &BankQuery,
    day: u32,
) -> Result<String, BenchError> {
    let path = queries_dir.join(query.sql_filename);
    let sql = fs::read_to_string(&path).map_err(|source| BenchError::Io { path, source })?;
    rebase_date_literals(&strip_sql_comments(&sql), day)
}

/// Drop full-line `--` comments (the headers document the query; Spark's CLI and the event
/// log stay readable without them).
fn strip_sql_comments(sql: &str) -> String {
    sql.lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Row count of `bank.pnl_daily` for the as-of date of `day` (P8 verification, not timed).
pub fn pnl_daily_count_sql(day: u32) -> String {
    format!(
        "SELECT COUNT(*) FROM bank.pnl_daily WHERE as_of_date = DATE '{}'",
        AsOfDates::for_day(day).as_of
    )
}

/// Label of a ledger day in the extra CSVs.
pub fn day_label(day: u32) -> &'static str {
    if day == BANK_INCREMENTAL_DAY {
        "incremental"
    } else {
        "base"
    }
}

/// Re-type a result set with the query's declared column types before comparison, so the
/// engine that happened to run first does not decide how the columns are compared.
pub fn retype(mut rs: ResultSet, query: &BankQuery) -> ResultSet {
    if rs.columns.len() == query.columns.len() {
        rs.columns = query.columns.to_vec();
    }
    rs
}

// ---------------------------------------------------------------------------------------------
// DataFusion execution with plan metrics.

/// DataFusion memory-pool implementation for a bounded bank session.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryPoolKind {
    /// `FairSpillPool`: spilling operators share the pool evenly.
    #[default]
    Fair,
    /// `GreedyMemoryPool`: first come, first served.
    Greedy,
}

impl MemoryPoolKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fair => "fair",
            Self::Greedy => "greedy",
        }
    }
}

/// Memory pool + spill directory for a bounded DataFusion session (`r/spill`, `r/joins`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SpillConfig {
    pub memory_pool_bytes: u64,
    pub spill_dir: String,
    /// Pool implementation; `fair` when absent (T29 schedules).
    #[serde(default)]
    pub pool: MemoryPoolKind,
}

/// Planner options of a bank DataFusion session (`r/joins`). `None` keeps DataFusion's value.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SessionOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_partitions: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefer_hash_join: Option<bool>,
}

impl SessionOptions {
    pub fn is_empty(&self) -> bool {
        self.target_partitions.is_none() && self.prefer_hash_join.is_none()
    }
}

/// Rebuild a session with a bounded memory pool and an explicit spill directory, keeping
/// the catalogs registered by `rdl_sql::connect`.
pub fn with_spill(ctx: &SessionContext, spill: &SpillConfig) -> Result<SessionContext, BenchError> {
    fs::create_dir_all(&spill.spill_dir).map_err(|source| BenchError::Io {
        path: spill.spill_dir.clone().into(),
        source,
    })?;
    let bytes = spill.memory_pool_bytes as usize;
    let pool: Arc<dyn MemoryPool> = match spill.pool {
        MemoryPoolKind::Fair => Arc::new(FairSpillPool::new(bytes)),
        MemoryPoolKind::Greedy => Arc::new(GreedyMemoryPool::new(bytes)),
    };
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .with_temp_file_path(&spill.spill_dir)
        .build_arc()
        .map_err(|e| BenchError::Config(format!("build spill runtime: {e}")))?;
    let state = SessionStateBuilder::new_from_existing(ctx.state())
        .with_runtime_env(runtime)
        .build();
    Ok(SessionContext::new_with_state(state))
}

/// Apply planner options to a session, keeping its catalogs and runtime.
pub fn with_session_options(
    ctx: &SessionContext,
    options: &SessionOptions,
) -> Result<SessionContext, BenchError> {
    if options.is_empty() {
        return Ok(ctx.clone());
    }
    let mut config = ctx.state().config().clone();
    if let Some(n) = options.target_partitions {
        if n == 0 {
            return Err(BenchError::Config(
                "target_partitions must be positive".into(),
            ));
        }
        config = config.with_target_partitions(n);
    }
    if let Some(prefer) = options.prefer_hash_join {
        config.options_mut().optimizer.prefer_hash_join = prefer;
    }
    let state = SessionStateBuilder::new_from_existing(ctx.state())
        .with_config(config)
        .build();
    Ok(SessionContext::new_with_state(state))
}

/// Result of one DataFusion statement with the metrics the bank report needs.
pub struct DfExecution {
    pub batches: Vec<RecordBatch>,
    pub plan_ms: f64,
    pub exec_ms: f64,
    pub spill_count: u64,
    pub spilled_bytes: u64,
    pub joins: String,
    /// Executed plan with statistics and metrics (the `EXPLAIN ANALYZE` view).
    pub analyzed_plan: String,
}

/// Physical plan with each operator's statistics (the `EXPLAIN` view before execution).
pub fn plan_with_statistics(plan: &Arc<dyn ExecutionPlan>) -> String {
    displayable(plan.as_ref())
        .set_show_statistics(true)
        .indent(true)
        .to_string()
}

/// Executed plan with statistics and metrics.
pub fn plan_with_metrics(plan: &Arc<dyn ExecutionPlan>) -> String {
    DisplayableExecutionPlan::with_metrics(plan.as_ref())
        .set_show_statistics(true)
        .indent(true)
        .to_string()
}

/// Plan, execute and collect one statement, then walk the executed plan for spill metrics and
/// the join operators DataFusion chose.
pub async fn execute_with_metrics(
    ctx: &SessionContext,
    sql: &str,
) -> Result<DfExecution, BenchError> {
    execute_observed(ctx, sql, |_| {}).await
}

/// [`execute_with_metrics`], calling `on_plan` with the physical plan before it executes.
pub async fn execute_observed(
    ctx: &SessionContext,
    sql: &str,
    mut on_plan: impl FnMut(&Arc<dyn ExecutionPlan>),
) -> Result<DfExecution, BenchError> {
    let to_err =
        |e: datafusion::error::DataFusionError| BenchError::Sql(rdl_sql::SqlError::Query(e));
    let planning = Instant::now();
    let plan = ctx
        .sql(sql)
        .await
        .map_err(to_err)?
        .create_physical_plan()
        .await
        .map_err(to_err)?;
    let plan_ms = planning.elapsed().as_secs_f64() * 1_000.0;
    on_plan(&plan);
    let execution = Instant::now();
    let schema = plan.schema();
    let mut batches = collect(plan.clone(), ctx.task_ctx())
        .await
        .map_err(to_err)?;
    let exec_ms = execution.elapsed().as_secs_f64() * 1_000.0;
    if batches.is_empty() {
        batches.push(RecordBatch::new_empty(schema));
    }
    let (spill_count, spilled_bytes) = plan_spill_metrics(&plan);
    Ok(DfExecution {
        batches,
        plan_ms,
        exec_ms,
        spill_count,
        spilled_bytes,
        joins: datafusion_join_summary(&plan),
        analyzed_plan: plan_with_metrics(&plan),
    })
}

fn walk(plan: &Arc<dyn ExecutionPlan>, visit: &mut impl FnMut(&Arc<dyn ExecutionPlan>)) {
    visit(plan);
    for child in plan.children() {
        walk(child, visit);
    }
}

/// Sum of `spill_count` / `spilled_bytes` over every operator of an executed plan.
pub fn plan_spill_metrics(plan: &Arc<dyn ExecutionPlan>) -> (u64, u64) {
    let mut count = 0u64;
    let mut bytes = 0u64;
    walk(plan, &mut |node| {
        if let Some(metrics) = node.metrics() {
            count += metrics.spill_count().unwrap_or(0) as u64;
            bytes += metrics.spilled_bytes().unwrap_or(0) as u64;
        }
    });
    (count, bytes)
}

/// Compact list of join operators, e.g. `HashJoinExec[Partitioned/Inner]×2; SortMergeJoinExec[Full]×1`.
pub fn datafusion_join_summary(plan: &Arc<dyn ExecutionPlan>) -> String {
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    walk(plan, &mut |node| {
        let name = node.name();
        if !name.contains("Join") {
            return;
        }
        let line = displayable(node.as_ref()).one_line().to_string();
        let field = |key: &str| {
            line.split(key)
                .nth(1)
                .and_then(|rest| rest.split([',', ' ']).next())
                .map(str::to_owned)
        };
        let detail = match (field("mode="), field("join_type=")) {
            (Some(mode), Some(join)) => format!("[{mode}/{join}]"),
            (None, Some(join)) => format!("[{join}]"),
            _ => String::new(),
        };
        *counts.entry(format!("{name}{detail}")).or_default() += 1;
    });
    format_counts(&counts)
}

fn format_counts(counts: &BTreeMap<String, usize>) -> String {
    counts
        .iter()
        .map(|(k, n)| format!("{k}×{n}"))
        .collect::<Vec<_>>()
        .join("; ")
}

// ---------------------------------------------------------------------------------------------
// Spark event log.

/// One Spark SQL execution reconstructed from an event log.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SparkExecution {
    pub execution_id: i64,
    pub start_ms: i64,
    pub end_ms: Option<i64>,
    pub description: String,
    pub joins: String,
    pub disk_bytes_spilled: u64,
    pub memory_bytes_spilled: u64,
}

const SPARK_JOIN_OPERATORS: [&str; 6] = [
    "BroadcastHashJoin",
    "ShuffledHashJoin",
    "SortMergeJoin",
    "BroadcastNestedLoopJoin",
    "CartesianProduct",
    "BroadcastNestedLoopJoinExec",
];

/// Join operators in a Spark physical plan description. With AQE only the final plan counts.
pub fn spark_join_summary(plan_description: &str) -> String {
    let plan = match plan_description.split_once("== Final Plan ==") {
        Some((_, after)) => after.split("== Initial Plan ==").next().unwrap_or(after),
        None => plan_description
            .split("== Physical Plan ==")
            .nth(1)
            .unwrap_or(plan_description),
    };
    let plan = plan.split("\n\n").next().unwrap_or(plan);
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for line in plan.lines() {
        let node = line.trim_start_matches(|c: char| {
            c.is_whitespace()
                || matches!(c, '+' | '-' | ':' | '*' | '(' | ')')
                || c.is_ascii_digit()
        });
        let Some(op) = SPARK_JOIN_OPERATORS.iter().find(|op| {
            node.starts_with(**op)
                && node[op.len()..]
                    .chars()
                    .next()
                    .is_none_or(|c| c == ' ' || c == '(')
        }) else {
            continue;
        };
        // Formatted plans (Spark 4 event logs): `BroadcastHashJoin LeftOuter BuildRight (70)`.
        // Simple plans: `SortMergeJoin [a#1], [b#2], Inner` / `BroadcastHashJoin [..], [..], LeftAnti, ..`.
        let rest = node[op.len()..].trim_start();
        let join_type = if rest.starts_with('[') {
            rest.split("], ").nth(2)
        } else {
            rest.split_whitespace().next()
        }
        .and_then(|t| t.split([',', ' ', '(']).next())
        .filter(|t| !t.is_empty() && t.chars().all(|c| c.is_ascii_alphabetic()));
        let key = match join_type {
            Some(t) => format!("{op}[{t}]"),
            None => (*op).to_owned(),
        };
        *counts.entry(key).or_default() += 1;
    }
    format_counts(&counts)
}

/// Parse a (possibly concatenated) Spark JSON event log into per-execution information.
pub fn parse_spark_event_log(text: &str) -> Vec<SparkExecution> {
    let mut executions: BTreeMap<i64, SparkExecution> = BTreeMap::new();
    let mut final_plans: HashMap<i64, String> = HashMap::new();
    let mut stage_to_exec: HashMap<i64, i64> = HashMap::new();
    let mut spills: Vec<(i64, u64, u64)> = Vec::new();

    for line in text.lines() {
        let Ok(event) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        let kind = event.get("Event").and_then(|v| v.as_str()).unwrap_or("");
        let int = |key: &str| event.get(key).and_then(serde_json::Value::as_i64);
        match kind {
            "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart" => {
                if let Some(id) = int("executionId") {
                    let plan = event
                        .get("physicalPlanDescription")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let entry = executions.entry(id).or_default();
                    entry.execution_id = id;
                    entry.start_ms = int("time").unwrap_or(0);
                    entry.description = event
                        .get("description")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned();
                    final_plans.entry(id).or_insert_with(|| plan.to_owned());
                }
            }
            "org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate" => {
                if let (Some(id), Some(plan)) = (
                    int("executionId"),
                    event
                        .get("physicalPlanDescription")
                        .and_then(|v| v.as_str()),
                ) {
                    final_plans.insert(id, plan.to_owned());
                }
            }
            "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd" => {
                if let Some(id) = int("executionId") {
                    executions.entry(id).or_default().end_ms = int("time");
                }
            }
            "SparkListenerJobStart" => {
                let exec_id = event
                    .get("Properties")
                    .and_then(|p| p.get("spark.sql.execution.id"))
                    .and_then(|v| v.as_str())
                    .and_then(|v| v.parse::<i64>().ok());
                if let (Some(exec_id), Some(stages)) =
                    (exec_id, event.get("Stage IDs").and_then(|v| v.as_array()))
                {
                    for stage in stages.iter().filter_map(serde_json::Value::as_i64) {
                        stage_to_exec.insert(stage, exec_id);
                    }
                }
            }
            "SparkListenerTaskEnd" => {
                let metrics = event.get("Task Metrics");
                let get = |key: &str| {
                    metrics
                        .and_then(|m| m.get(key))
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0)
                };
                if let Some(stage) = int("Stage ID") {
                    spills.push((
                        stage,
                        get("Disk Bytes Spilled"),
                        get("Memory Bytes Spilled"),
                    ));
                }
            }
            _ => {}
        }
    }
    for (stage, disk, memory) in spills {
        if let Some(exec) = stage_to_exec
            .get(&stage)
            .and_then(|id| executions.get_mut(id))
        {
            exec.disk_bytes_spilled += disk;
            exec.memory_bytes_spilled += memory;
        }
    }
    for (id, exec) in &mut executions {
        if let Some(plan) = final_plans.get(id) {
            exec.joins = spark_join_summary(plan);
        }
    }
    executions.into_values().collect()
}

/// Spill and join information attributed to one timed Spark query.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SparkQueryAttribution {
    pub disk_bytes_spilled: u64,
    pub memory_bytes_spilled: u64,
    pub joins: String,
    pub executions: usize,
}

/// Attribute executions to a query by wall-clock window (epoch ms, ±500 ms slack). The
/// BEGIN/END sentinel `SELECT`s of the framed spark-sql session are ignored.
pub fn attribute_spark_executions(
    executions: &[SparkExecution],
    start_ms: i64,
    end_ms: i64,
) -> SparkQueryAttribution {
    let mut out = SparkQueryAttribution::default();
    let mut joins: Vec<&str> = Vec::new();
    for exec in executions {
        if exec.start_ms < start_ms - 500 || exec.start_ms > end_ms + 500 {
            continue;
        }
        if exec.description.contains("__RDL_") {
            continue;
        }
        out.executions += 1;
        out.disk_bytes_spilled += exec.disk_bytes_spilled;
        out.memory_bytes_spilled += exec.memory_bytes_spilled;
        if !exec.joins.is_empty() {
            joins.push(&exec.joins);
        }
    }
    out.joins = joins.join(" | ");
    out
}

// ---------------------------------------------------------------------------------------------
// Per-query resource windows.

/// Explicit cgroup samples taken right before and right after one query.
#[derive(Clone, Debug)]
pub struct QueryWindow {
    pub round: u32,
    pub qid: u8,
    pub start_epoch_ms: i64,
    pub end_epoch_ms: i64,
    pub start: Vec<ResourceSample>,
    pub end: Vec<ResourceSample>,
}

fn total_mem(samples: &[ResourceSample]) -> Option<f64> {
    (!samples.is_empty()).then(|| samples.iter().map(|s| s.mem_bytes as f64).sum())
}

/// `(peak memory above the pre-query level, CPU seconds)` for one query: the peak is the
/// highest per-timestamp memory sum among the end sample and the round's 1 s samples inside
/// the window, minus the pre-query sum; CPU seconds are the cgroup `usage_usec` deltas.
pub fn window_metrics(
    window: &QueryWindow,
    round_samples: &[ResourceSample],
) -> (Option<f64>, Option<f64>) {
    let Some(base) = total_mem(&window.start) else {
        return (None, None);
    };
    let (Some(first), Some(last)) = (
        window.start.first().map(|s| s.ts.as_str()),
        window.end.first().map(|s| s.ts.as_str()),
    ) else {
        return (None, None);
    };
    let mut by_ts: BTreeMap<&str, f64> = BTreeMap::new();
    for s in round_samples
        .iter()
        .filter(|s| s.ts.as_str() >= first && s.ts.as_str() <= last)
    {
        *by_ts.entry(s.ts.as_str()).or_default() += s.mem_bytes as f64;
    }
    let peak = by_ts
        .values()
        .copied()
        .chain(total_mem(&window.end))
        .fold(base, f64::max);
    let start_cpu: HashMap<&str, u64> = window
        .start
        .iter()
        .map(|s| (s.container.as_str(), s.cpu_usec))
        .collect();
    let cpu_usec: u64 = window
        .end
        .iter()
        .filter_map(|s| {
            start_cpu
                .get(s.container.as_str())
                .map(|start| s.cpu_usec.saturating_sub(*start))
        })
        .sum();
    (Some(peak - base), Some(cpu_usec as f64 / 1_000_000.0))
}

// ---------------------------------------------------------------------------------------------
// Extra outputs: bank_queries.csv and bank_jobs.csv.

/// One row of `bank_queries.csv` (per stack, config, day, round and query).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BankQueryRecord {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub day: String,
    pub round: u32,
    pub query: String,
    pub status: String,
    pub wall_ms: Option<f64>,
    pub exec_ms: Option<f64>,
    pub peak_mem_delta_bytes: Option<f64>,
    pub cpu_secs: Option<f64>,
    pub spill_count: Option<u64>,
    pub spilled_bytes: Option<u64>,
    pub memory_spilled_bytes: Option<u64>,
    pub joins: String,
    /// Query start and end (Unix ms); a query killed with its worker ends when the parent
    /// noticed the worker was gone.
    pub start_epoch_ms: Option<i64>,
    pub end_epoch_ms: Option<i64>,
}

/// One row of `bank_jobs.csv` (one daily job = P1..P12 in one round).
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct BankJobRecord {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub day: String,
    pub round: u32,
    pub phase: String,
    /// `OK` when every planned query ran and matched, otherwise `FAIL`.
    pub status: String,
    /// Queries that did not match, e.g. `p02:FAIL;p09:FAIL` (plus `missing:N`).
    pub failed_queries: String,
    /// From the first query's start to the last query's end, failed queries and worker
    /// restarts included. Falls back to the sum of query wall times without timestamps.
    pub job_wall_ms: Option<f64>,
    /// Sum of per-query wall times (P1..P12) including P8's write.
    pub query_wall_sum_ms: Option<f64>,
    pub job_exec_ms: Option<f64>,
    pub match_count: usize,
    pub mismatch_count: usize,
    pub fail_count: usize,
    pub peak_mem_bytes: Option<f64>,
    pub cpu_secs: Option<f64>,
    /// Incremental day only: time to append day 91 through rdl-loader.
    pub append_ms: Option<f64>,
    /// Incremental day, Stack J only: DROP TABLE + register_table of the appended tables.
    pub register_ms: Option<f64>,
}

/// Job status labels in `bank_jobs.csv`.
pub const JOB_OK: &str = "OK";
pub const JOB_FAIL: &str = "FAIL";

impl BankJobRecord {
    /// Aggregate the per-query rows of one job (one round of one day). `rows` may come from
    /// several worker processes when a worker was killed and restarted mid-round; `planned` is
    /// the number of queries the round was scheduled to run. The job's wall time spans the first
    /// query's start to the last query's end, failed queries and restarts included.
    pub fn from_round(
        rows: &[&BankQueryRecord],
        planned: usize,
        phase: &str,
        round_samples: &[ResourceSample],
    ) -> Option<Self> {
        let first = *rows.first()?;
        let sum = |f: fn(&BankQueryRecord) -> Option<f64>| {
            let values: Vec<f64> = rows.iter().filter_map(|r| f(r)).collect();
            (!values.is_empty()).then(|| values.iter().sum())
        };
        let start = rows.iter().filter_map(|r| r.start_epoch_ms).min();
        let end = rows.iter().filter_map(|r| r.end_epoch_ms).max();
        let query_wall_sum_ms = sum(|r| r.wall_ms);
        let job_wall_ms = match (start, end) {
            (Some(s), Some(e)) if e >= s => Some((e - s) as f64),
            _ => query_wall_sum_ms,
        };
        let mut failed: Vec<String> = rows
            .iter()
            .filter(|r| r.status != "MATCH")
            .map(|r| format!("{}:{}", r.query, r.status))
            .collect();
        if rows.len() < planned {
            failed.push(format!("missing:{}", planned - rows.len()));
        }
        let mut by_ts: BTreeMap<&str, f64> = BTreeMap::new();
        for s in round_samples {
            *by_ts.entry(s.ts.as_str()).or_default() += s.mem_bytes as f64;
        }
        // CPU per container = sum of increases between consecutive samples. A drop means the
        // container was recreated (worker restarted after a kill): its counter starts again
        // from zero, so the new value is all new work.
        let mut by_container: HashMap<&str, Vec<(&str, u64)>> = HashMap::new();
        for s in round_samples {
            by_container
                .entry(s.container.as_str())
                .or_default()
                .push((s.ts.as_str(), s.cpu_usec));
        }
        let cpu: HashMap<&str, u64> = by_container
            .into_iter()
            .map(|(name, mut points)| {
                points.sort_by(|a, b| a.0.cmp(b.0));
                let used = points
                    .windows(2)
                    .map(|w| {
                        let (prev, cur) = (w[0].1, w[1].1);
                        if cur >= prev { cur - prev } else { cur }
                    })
                    .sum();
                (name, used)
            })
            .collect();
        Some(Self {
            stack: first.stack.clone(),
            config: first.config.clone(),
            scale: first.scale.clone(),
            day: first.day.clone(),
            round: first.round,
            phase: phase.to_owned(),
            status: if failed.is_empty() { JOB_OK } else { JOB_FAIL }.to_owned(),
            failed_queries: failed.join(";"),
            job_wall_ms,
            query_wall_sum_ms,
            job_exec_ms: sum(|r| r.exec_ms),
            match_count: rows.iter().filter(|r| r.status == "MATCH").count(),
            mismatch_count: rows.iter().filter(|r| r.status == "MISMATCH").count(),
            fail_count: rows
                .iter()
                .filter(|r| r.status != "MATCH" && r.status != "MISMATCH")
                .count(),
            peak_mem_bytes: by_ts.values().copied().reduce(f64::max),
            cpu_secs: (!cpu.is_empty()).then(|| cpu.values().sum::<u64>() as f64 / 1_000_000.0),
            append_ms: None,
            register_ms: None,
        })
    }
}

fn opt_f64(v: Option<f64>) -> String {
    v.map_or_else(String::new, |v| format!("{v:.3}"))
}

fn opt_u64(v: Option<u64>) -> String {
    v.map_or_else(String::new, |v| v.to_string())
}

fn opt_i64(v: Option<i64>) -> String {
    v.map_or_else(String::new, |v| v.to_string())
}

fn csv_err(e: impl std::fmt::Display) -> BenchError {
    BenchError::Csv(e.to_string())
}

pub fn write_bank_queries_csv(path: &Path, rows: &[BankQueryRecord]) -> Result<(), BenchError> {
    let mut wtr = csv::Writer::from_path(path).map_err(csv_err)?;
    wtr.write_record([
        "stack",
        "config",
        "scale",
        "day",
        "round",
        "query",
        "status",
        "wall_ms",
        "exec_ms",
        "peak_mem_delta_bytes",
        "cpu_secs",
        "spill_count",
        "spilled_bytes",
        "memory_spilled_bytes",
        "joins",
        "start_epoch_ms",
        "end_epoch_ms",
    ])
    .map_err(csv_err)?;
    for r in rows {
        wtr.write_record([
            r.stack.as_str(),
            r.config.as_str(),
            r.scale.as_str(),
            r.day.as_str(),
            &r.round.to_string(),
            r.query.as_str(),
            r.status.as_str(),
            &opt_f64(r.wall_ms),
            &opt_f64(r.exec_ms),
            &opt_f64(r.peak_mem_delta_bytes),
            &opt_f64(r.cpu_secs),
            &opt_u64(r.spill_count),
            &opt_u64(r.spilled_bytes),
            &opt_u64(r.memory_spilled_bytes),
            r.joins.as_str(),
            &opt_i64(r.start_epoch_ms),
            &opt_i64(r.end_epoch_ms),
        ])
        .map_err(csv_err)?;
    }
    wtr.flush().map_err(|source| BenchError::Io {
        path: path.to_path_buf(),
        source,
    })
}

pub fn write_bank_jobs_csv(path: &Path, rows: &[BankJobRecord]) -> Result<(), BenchError> {
    let mut wtr = csv::Writer::from_path(path).map_err(csv_err)?;
    wtr.write_record([
        "stack",
        "config",
        "scale",
        "day",
        "round",
        "phase",
        "job_wall_ms",
        "job_exec_ms",
        "match_count",
        "mismatch_count",
        "fail_count",
        "peak_mem_bytes",
        "cpu_secs",
        "append_ms",
        "register_ms",
        "status",
        "failed_queries",
        "query_wall_sum_ms",
    ])
    .map_err(csv_err)?;
    for r in rows {
        wtr.write_record([
            r.stack.as_str(),
            r.config.as_str(),
            r.scale.as_str(),
            r.day.as_str(),
            &r.round.to_string(),
            r.phase.as_str(),
            &opt_f64(r.job_wall_ms),
            &opt_f64(r.job_exec_ms),
            &r.match_count.to_string(),
            &r.mismatch_count.to_string(),
            &r.fail_count.to_string(),
            &opt_f64(r.peak_mem_bytes),
            &opt_f64(r.cpu_secs),
            &opt_f64(r.append_ms),
            &opt_f64(r.register_ms),
            r.status.as_str(),
            r.failed_queries.as_str(),
            &opt_f64(r.query_wall_sum_ms),
        ])
        .map_err(csv_err)?;
    }
    wtr.flush().map_err(|source| BenchError::Io {
        path: path.to_path_buf(),
        source,
    })
}

/// Read every Spark event-log file under `dir`, including Spark 4 rolling logs
/// (`eventlog_v2_<app>/events_<n>_<app>`), concatenated in path order.
pub fn read_spark_event_dir(dir: &Path) -> String {
    fn visit(dir: &Path, files: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(&path, files);
            } else if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| !n.starts_with('.') && !n.starts_with("appstatus"))
            {
                files.push(path);
            }
        }
    }
    let mut files = Vec::new();
    visit(dir, &mut files);
    files.sort();
    let mut text = String::new();
    for file in files {
        if let Ok(content) = fs::read_to_string(&file) {
            text.push_str(&content);
            text.push('\n');
        }
    }
    text
}

/// Parse every Spark application log under `dir` separately. Each spark-sql session is its
/// own application and restarts execution and stage ids at 0, so logs must not be merged
/// before parsing. A Spark 4 rolling log (`eventlog_v2_<app>/events_<n>_<app>`) is one
/// application; a plain file is one application.
pub fn parse_spark_event_dir(dir: &Path) -> Vec<SparkExecution> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut apps: Vec<std::path::PathBuf> = entries.flatten().map(|e| e.path()).collect();
    apps.sort();
    let mut out = Vec::new();
    for app in apps {
        let text = if app.is_dir() {
            read_spark_event_dir(&app)
        } else if app
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| !n.starts_with('.'))
        {
            fs::read_to_string(&app).unwrap_or_default()
        } else {
            continue;
        };
        out.extend(parse_spark_event_log(&text));
    }
    out
}

fn normalize_sql(sql: &str) -> String {
    sql.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim_end_matches(';')
        .trim_end()
        .to_owned()
}

/// Attribute Spark executions to Stack J bank records by SQL text. `records` must be in
/// execution order (as written); each record takes the next unused execution, in start-time
/// order, whose description equals the query text sent for that record's day. The framed
/// session's sentinel `SELECT`s and the P8 row counts never match a query text. Returns the
/// number of records attributed.
pub fn attribute_spark_by_sql(
    executions: &[SparkExecution],
    records: &mut [&mut BankQueryRecord],
    queries_dir: &Path,
) -> usize {
    let mut ordered: Vec<&SparkExecution> = executions.iter().collect();
    ordered.sort_by_key(|e| (e.start_ms, e.execution_id));
    let normalized: Vec<String> = ordered
        .iter()
        .map(|e| normalize_sql(&e.description))
        .collect();
    let mut cursor = 0usize;
    let mut attributed = 0usize;
    for rec in records.iter_mut() {
        let day = if rec.day == "incremental" {
            BANK_INCREMENTAL_DAY
        } else {
            BANK_BASE_DAYS
        };
        let Some(qid) = rec
            .query
            .strip_prefix('p')
            .and_then(|q| q.parse::<u8>().ok())
        else {
            continue;
        };
        let Ok(query) = bank_query(qid) else { continue };
        let Ok(sql) = load_bank_sql(queries_dir, query, day) else {
            continue;
        };
        let expected = normalize_sql(&sql);
        let Some(offset) = normalized[cursor..].iter().position(|d| *d == expected) else {
            continue;
        };
        let exec = ordered[cursor + offset];
        cursor += offset + 1;
        rec.spilled_bytes = Some(exec.disk_bytes_spilled);
        rec.memory_spilled_bytes = Some(exec.memory_bytes_spilled);
        rec.joins = exec.joins.clone();
        attributed += 1;
    }
    attributed
}

/// Re-derive Stack J spill bytes and join operators in `bank_queries.csv` from the Spark event
/// logs saved under `<results>/spark-events/<stack>-<config>-sf<scale>/`. The original CSV is
/// kept as `bank_queries.csv.orig`. Returns the number of rows attributed.
pub fn reattribute_spark_event_logs(
    results_dir: &Path,
    queries_dir: &Path,
) -> Result<usize, BenchError> {
    let csv_path = results_dir.join("bank_queries.csv");
    let mut rows: Vec<BankQueryRecord> = csv::Reader::from_path(&csv_path)
        .map_err(csv_err)?
        .deserialize()
        .collect::<Result<_, _>>()
        .map_err(csv_err)?;
    let events_root = results_dir.join("spark-events");
    let mut attributed = 0usize;
    let groups: Vec<(String, String, String)> = {
        let mut g: Vec<_> = rows
            .iter()
            .filter(|r| r.stack == "j")
            .map(|r| (r.stack.clone(), r.config.clone(), r.scale.clone()))
            .collect();
        g.dedup();
        g.sort();
        g.dedup();
        g
    };
    for (stack, config, scale) in groups {
        let dir = events_root.join(format!("{stack}-{config}-sf{}", scale.replace('.', "_")));
        let executions = parse_spark_event_dir(&dir);
        let mut group: Vec<&mut BankQueryRecord> = rows
            .iter_mut()
            .filter(|r| r.stack == stack && r.config == config && r.scale == scale)
            .collect();
        attributed += attribute_spark_by_sql(&executions, &mut group, queries_dir);
    }
    let backup = results_dir.join("bank_queries.csv.orig");
    if !backup.exists() {
        fs::copy(&csv_path, &backup).map_err(|source| BenchError::Io {
            path: backup.clone(),
            source,
        })?;
    }
    write_bank_queries_csv(&csv_path, &rows)?;
    Ok(attributed)
}

#[cfg(test)]
mod tests;

/// One seeded table (rows / Parquet bytes) recorded in the manifest.
#[derive(Clone, Debug, Serialize)]
pub struct SeededTable {
    pub table: String,
    pub rows: u64,
    pub bytes: u64,
    pub files: usize,
}

/// Bank section of `manifest.json` (omitted for TPC-H runs) plus the in-memory rows of the
/// extra CSV files.
#[derive(Clone, Debug, Default, Serialize)]
pub struct BankManifest {
    pub generator_seed: u64,
    pub base_as_of: String,
    pub incremental_as_of: String,
    pub job: String,
    pub p8_write_path: String,
    pub incremental_day: String,
    pub spill: String,
    /// `RDL_BENCH_TARGETS` / `RDL_BENCH_BANK_QUERIES` in effect (screening runs only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_filters: Option<String>,
    pub spark_instrumentation: String,
    pub comparison: String,
    /// `"<stack>/<config>/sf<scale>"` -> seeded tables (rows, Parquet bytes).
    pub seeded_tables: BTreeMap<String, Vec<SeededTable>>,
    /// `"sf<scale>/<day>/<query>"` -> the run whose result became the comparison baseline.
    pub baseline_sources: BTreeMap<String, String>,
    #[serde(skip)]
    pub queries: Vec<BankQueryRecord>,
    #[serde(skip)]
    pub jobs: Vec<BankJobRecord>,
}

impl BankManifest {
    pub fn write_csvs(&self, dir: &Path) -> Result<(), BenchError> {
        if self.queries.is_empty() && self.jobs.is_empty() {
            return Ok(());
        }
        write_bank_queries_csv(&dir.join("bank_queries.csv"), &self.queries)?;
        write_bank_jobs_csv(&dir.join("bank_jobs.csv"), &self.jobs)
    }
}
