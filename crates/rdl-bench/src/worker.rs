use std::{
    fs,
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};

use rdl_common::Config;
use serde::{Deserialize, Serialize};
use tokio::process::{Child, Command};

use crate::{
    BenchError,
    adapter::from_arrow_batches,
    bank::{self, SessionOptions, SpillConfig},
    compare::ResultSet,
    plan::StackKind,
    profile::ServiceLimit,
    tpch::{load_query_sql, query_by_id},
};

/// One round's query execution plan passed to `rdl bench-worker`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerRoundPlan {
    pub round: u32,
    pub phase: String,
    pub queries: Vec<u8>,
}

/// Complete schedule passed to `rdl bench-worker`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerSchedule {
    pub rounds: Vec<WorkerRoundPlan>,
    /// Bank workload options; `None` runs TPC-H exactly as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bank: Option<BankWorkerOptions>,
}

/// Bank workload options for one worker invocation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BankWorkerOptions {
    /// Ledger day the job describes (90 = base day, 91 = incremental day).
    pub as_of_day: u32,
    /// `r/spill`, `r/joins`: bounded memory pool and spill directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spill: Option<SpillConfig>,
    /// `r/joins`: planner options (`target_partitions`, `prefer_hash_join`).
    #[serde(default, skip_serializing_if = "SessionOptions::is_empty")]
    pub session: SessionOptions,
}

/// NDJSON event streamed by `rdl bench-worker` on stdout.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum WorkerEvent {
    Ready {
        target_partitions: usize,
        available_parallelism: usize,
        cgroup_cpu_max: Option<String>,
        cgroup_memory_max: Option<String>,
    },
    RoundStart {
        round: u32,
        phase: String,
    },
    Query {
        round: u32,
        qid: u8,
        plan_ms: Option<f64>,
        exec_ms: Option<f64>,
        wall_ms: f64,
        result_set: Option<ResultSet>,
        error: Option<String>,
    },
    /// Bank workload only: emitted right before a query starts so the parent can sample
    /// the cgroups at the query boundary.
    QueryStart {
        round: u32,
        qid: u8,
    },
    /// Bank workload only: physical plan with operator statistics, emitted after planning and
    /// before execution (so it survives a worker that is killed while executing).
    QueryPlan {
        round: u32,
        qid: u8,
        plan: String,
    },
    /// Bank workload only: executed-plan metrics of the query just reported.
    QueryMetrics {
        round: u32,
        qid: u8,
        spill_count: u64,
        spilled_bytes: u64,
        joins: String,
        /// Executed plan with statistics and metrics (`EXPLAIN ANALYZE` view).
        #[serde(default)]
        analyzed_plan: Option<String>,
    },
    RoundEnd {
        round: u32,
    },
}

/// Execute the containerized DataFusion cold-start probe (`SELECT 1` + `information_schema.tables`).
pub async fn run_worker_probe(config: &Config) -> Result<(), BenchError> {
    let ctx = rdl_sql::connect(config).await?;
    let _ = rdl_sql::run_query(&ctx, "SELECT 1").await?;
    let _ = rdl_sql::run_query(
        &ctx,
        "SELECT table_name FROM information_schema.tables LIMIT 1",
    )
    .await?;
    Ok(())
}

/// Execute all scheduled rounds inside a single DataFusion `SessionContext`, streaming
/// structured [`WorkerEvent`] items to `emit` (result comparison runs in the parent process).
pub async fn run_worker_schedule<F>(
    config: &Config,
    queries_dir: &Path,
    schedule: &WorkerSchedule,
    query_timeout: Duration,
    mut emit: F,
) -> Result<(), BenchError>
where
    F: FnMut(&WorkerEvent) -> Result<(), BenchError>,
{
    let mut ctx = rdl_sql::connect(config).await?;
    if let Some(spill) = schedule.bank.as_ref().and_then(|b| b.spill.as_ref()) {
        ctx = bank::with_spill(&ctx, spill)?;
    }
    if let Some(bank_options) = &schedule.bank {
        ctx = bank::with_session_options(&ctx, &bank_options.session)?;
    }
    let target_partitions = ctx.state().config().target_partitions();
    let available_parallelism = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let (cgroup_cpu_max, cgroup_memory_max) = read_container_own_cgroup_limits();

    emit(&WorkerEvent::Ready {
        target_partitions,
        available_parallelism,
        cgroup_cpu_max,
        cgroup_memory_max,
    })?;

    for round_plan in &schedule.rounds {
        emit(&WorkerEvent::RoundStart {
            round: round_plan.round,
            phase: round_plan.phase.clone(),
        })?;

        for &qid in &round_plan.queries {
            if let Some(bank_options) = &schedule.bank {
                emit(&WorkerEvent::QueryStart {
                    round: round_plan.round,
                    qid,
                })?;
                let (event, metrics) = execute_bank_worker_query(
                    &ctx,
                    queries_dir,
                    round_plan.round,
                    qid,
                    bank_options.as_of_day,
                    query_timeout,
                    &mut emit,
                )
                .await;
                emit(&event)?;
                if let Some(metrics) = metrics {
                    emit(&metrics)?;
                }
                continue;
            }
            let event =
                execute_worker_query(&ctx, queries_dir, round_plan.round, qid, query_timeout).await;
            emit(&event)?;
        }

        emit(&WorkerEvent::RoundEnd {
            round: round_plan.round,
        })?;
    }

    Ok(())
}

/// Execute one bank step and return its `Query` event plus a `QueryMetrics` event. P8 is the
/// write-back: its result is the number of rows the insert added to `bank.pnl_daily` for the
/// as-of date (counted before and after, outside the timed section).
#[allow(clippy::too_many_arguments)]
async fn execute_bank_worker_query<F>(
    ctx: &rdl_sql::SessionContext,
    queries_dir: &Path,
    round: u32,
    qid: u8,
    as_of_day: u32,
    query_timeout: Duration,
    emit: &mut F,
) -> (WorkerEvent, Option<WorkerEvent>)
where
    F: FnMut(&WorkerEvent) -> Result<(), BenchError>,
{
    let failed = |wall_ms: f64, error: String| {
        (
            WorkerEvent::Query {
                round,
                qid,
                plan_ms: None,
                exec_ms: None,
                wall_ms,
                result_set: None,
                error: Some(error),
            },
            None,
        )
    };
    let query = match bank::bank_query(qid) {
        Ok(q) => q,
        Err(err) => return failed(0.0, err.to_string()),
    };
    let sql = match bank::load_bank_sql(queries_dir, query, as_of_day) {
        Ok(sql) => sql,
        Err(err) => return failed(0.0, err.to_string()),
    };
    let count_rows = |batches: &[arrow_array::RecordBatch]| -> Result<i64, BenchError> {
        let rs = from_arrow_batches(batches)?;
        match rs.rows.first().and_then(|r| r.first()) {
            Some(crate::compare::Cell::Value(v)) => v
                .parse::<i64>()
                .map_err(|e| BenchError::Config(format!("invalid count `{v}`: {e}"))),
            _ => Err(BenchError::Config("count query returned no rows".into())),
        }
    };
    let before = if query.writes {
        match bank::execute_with_metrics(ctx, &bank::pnl_daily_count_sql(as_of_day)).await {
            Ok(exec) => match count_rows(&exec.batches) {
                Ok(n) => Some(n),
                Err(err) => return failed(0.0, format!("pre-insert count: {err}")),
            },
            Err(err) => return failed(0.0, format!("pre-insert count: {err}")),
        }
    } else {
        None
    };

    let wall_t0 = Instant::now();
    let on_plan = |plan: &std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>| {
        // Best effort: a lost plan line must not fail the query.
        let _ = emit(&WorkerEvent::QueryPlan {
            round,
            qid,
            plan: bank::plan_with_statistics(plan),
        });
    };
    let outcome =
        tokio::time::timeout(query_timeout, bank::execute_observed(ctx, &sql, on_plan)).await;
    let wall_ms = wall_t0.elapsed().as_secs_f64() * 1_000.0;
    let exec = match outcome {
        Err(_) => {
            return failed(
                wall_ms,
                format!("timed out after {}s", query_timeout.as_secs()),
            );
        }
        Ok(Err(err)) => return failed(wall_ms, err.to_string()),
        Ok(Ok(exec)) => exec,
    };
    let metrics = WorkerEvent::QueryMetrics {
        round,
        qid,
        spill_count: exec.spill_count,
        spilled_bytes: exec.spilled_bytes,
        joins: exec.joins.clone(),
        analyzed_plan: Some(exec.analyzed_plan.clone()),
    };
    let result_set = match before {
        Some(before) => {
            let after = match bank::execute_with_metrics(ctx, &bank::pnl_daily_count_sql(as_of_day))
                .await
            {
                Ok(e) => count_rows(&e.batches),
                Err(err) => Err(err),
            };
            after.map(|after| {
                ResultSet::new(
                    vec![crate::compare::ColumnType::Integer],
                    vec![vec![crate::compare::Cell::Value(
                        (after - before).to_string(),
                    )]],
                )
            })
        }
        None => from_arrow_batches(&exec.batches),
    };
    let event = match result_set {
        Ok(rs) => WorkerEvent::Query {
            round,
            qid,
            plan_ms: Some(exec.plan_ms),
            exec_ms: Some(exec.exec_ms),
            wall_ms,
            result_set: Some(rs),
            error: None,
        },
        Err(err) => WorkerEvent::Query {
            round,
            qid,
            plan_ms: Some(exec.plan_ms),
            exec_ms: Some(exec.exec_ms),
            wall_ms,
            result_set: None,
            error: Some(err.to_string()),
        },
    };
    (event, Some(metrics))
}

async fn execute_worker_query(
    ctx: &rdl_sql::SessionContext,
    queries_dir: &Path,
    round: u32,
    qid: u8,
    query_timeout: Duration,
) -> WorkerEvent {
    let query = match query_by_id(qid) {
        Ok(q) => q,
        Err(err) => {
            return WorkerEvent::Query {
                round,
                qid,
                plan_ms: None,
                exec_ms: None,
                wall_ms: 0.0,
                result_set: None,
                error: Some(err.to_string()),
            };
        }
    };

    let sql = match load_query_sql(queries_dir, query) {
        Ok(s) => s,
        Err(err) => {
            return WorkerEvent::Query {
                round,
                qid,
                plan_ms: None,
                exec_ms: None,
                wall_ms: 0.0,
                result_set: None,
                error: Some(err.to_string()),
            };
        }
    };

    let wall_t0 = Instant::now();
    let outcome = tokio::time::timeout(query_timeout, rdl_sql::run_query(ctx, &sql)).await;
    let wall_ms = wall_t0.elapsed().as_secs_f64() * 1_000.0;

    match outcome {
        Err(_) => WorkerEvent::Query {
            round,
            qid,
            plan_ms: None,
            exec_ms: None,
            wall_ms,
            result_set: None,
            error: Some(format!("timed out after {}s", query_timeout.as_secs())),
        },
        Ok(Err(err)) => WorkerEvent::Query {
            round,
            qid,
            plan_ms: None,
            exec_ms: None,
            wall_ms,
            result_set: None,
            error: Some(err.to_string()),
        },
        Ok(Ok(res)) => match from_arrow_batches(&res.batches) {
            Ok(result_set) => WorkerEvent::Query {
                round,
                qid,
                plan_ms: Some(res.plan_ms),
                exec_ms: Some(res.exec_ms),
                wall_ms,
                result_set: Some(result_set),
                error: None,
            },
            Err(err) => WorkerEvent::Query {
                round,
                qid,
                plan_ms: Some(res.plan_ms),
                exec_ms: Some(res.exec_ms),
                wall_ms,
                result_set: None,
                error: Some(err.to_string()),
            },
        },
    }
}

fn read_container_own_cgroup_limits() -> (Option<String>, Option<String>) {
    let cpu_max = fs::read_to_string("/sys/fs/cgroup/cpu.max")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let memory_max = fs::read_to_string("/sys/fs/cgroup/memory.max")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    (cpu_max, memory_max)
}

/// Deterministic container name for the cgroup-constrained DataFusion worker (`rdl-bench-<stack>-datafusion`).
pub fn worker_container_name(stack: StackKind) -> String {
    format!("rdl-bench-{}-datafusion", stack.as_str())
}

/// Force-remove any lingering DataFusion worker container by name.
pub fn remove_worker_container(container_name: &str) {
    let _ = std::process::Command::new("docker")
        .args(["rm", "-f", container_name])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

/// Parameters for launching the cgroup-constrained `rdl bench-worker` container via `docker run`.
pub struct WorkerContainerSpec<'a> {
    pub container_name: &'a str,
    pub runtime_image: &'a str,
    pub rdl_binary_path: &'a Path,
    pub queries_root_dir: &'a Path,
    pub limit: &'a ServiceLimit,
    pub config: &'a Config,
    pub query_timeout_secs: u64,
    /// Sub-directory of `bench/queries` passed as `--queries-dir` (`tpch` or `bank`).
    pub queries_subdir: &'a str,
}

/// Spawn a cgroup-constrained `rdl bench-worker` container (`docker run --rm --cpus ... --memory ... --memory-swap ... --network host`).
///
/// Connection settings are passed strictly via `-e` environment variables; no `.env` file is mounted.
pub fn spawn_worker_container(
    spec: &WorkerContainerSpec<'_>,
    probe_only: bool,
    schedule: Option<&WorkerSchedule>,
) -> Result<Child, BenchError> {
    remove_worker_container(spec.container_name);

    let (access_key, secret_key) = spec.config.s3_credentials();
    let mem_arg = format!("{}m", spec.limit.memory_mb);
    let cpus_arg = format!("{:.2}", spec.limit.cpus);
    let bin_mount = format!("{}:/usr/local/bin/rdl:ro", spec.rdl_binary_path.display());
    let queries_mount = format!("{}:/bench/queries:ro", spec.queries_root_dir.display());

    let mut cmd = Command::new("docker");
    cmd.args([
        "run",
        "--rm",
        "--name",
        spec.container_name,
        "--cpus",
        &cpus_arg,
        "--memory",
        &mem_arg,
        "--memory-swap",
        &mem_arg,
        "--network",
        "host",
        "-v",
        &bin_mount,
        "-v",
        &queries_mount,
    ]);

    // `debian:bookworm-slim` omits system CA certificates, while reqwest's rustls client
    // requires a CA bundle at startup even for local HTTP endpoints. Mount the host's public
    // CA bundle read-only when present.
    if let Some(ca_bundle) = find_host_ca_bundle() {
        cmd.args([
            "-v",
            &format!(
                "{}:/etc/ssl/certs/ca-certificates.crt:ro",
                ca_bundle.display()
            ),
            "-e",
            "SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt",
        ]);
    }

    cmd.args([
        "-e",
        &format!("RDL_S3_ENDPOINT={}", spec.config.s3_endpoint),
        "-e",
        &format!(
            "RDL_WAREHOUSE_S3_ENDPOINT={}",
            spec.config.warehouse_s3_endpoint
        ),
        "-e",
        &format!("RDL_LAKEKEEPER_URL={}", spec.config.lakekeeper_url),
        "-e",
        &format!("RDL_WAREHOUSE={}", spec.config.warehouse),
        "-e",
        &format!("RDL_NAMESPACE={}", spec.config.namespace),
        "-e",
        &format!("RUSTFS_ACCESS_KEY={access_key}"),
        "-e",
        &format!("RUSTFS_SECRET_KEY={secret_key}"),
        spec.runtime_image,
        "/usr/local/bin/rdl",
        "bench-worker",
        "--queries-dir",
        &format!("/bench/queries/{}", spec.queries_subdir),
        "--timeout-secs",
        &spec.query_timeout_secs.to_string(),
    ]);

    if probe_only {
        cmd.arg("--probe");
    } else if let Some(sched) = schedule {
        let json = serde_json::to_string(sched)
            .map_err(|e| BenchError::Json(format!("serialize worker schedule: {e}")))?;
        cmd.args(["--schedule-json", &json]);
    }

    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    cmd.spawn().map_err(|source| BenchError::Command {
        command: format!("docker run {}", spec.container_name),
        message: source.to_string(),
    })
}

fn find_host_ca_bundle() -> Option<&'static Path> {
    [
        Path::new("/etc/ssl/certs/ca-certificates.crt"),
        Path::new("/etc/pki/tls/certs/ca-bundle.crt"),
        Path::new("/etc/ssl/ca-bundle.pem"),
    ]
    .into_iter()
    .find(|p| p.is_file())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compare::{Cell, ColumnType};

    #[test]
    fn worker_events_round_trip_as_ndjson() -> Result<(), BenchError> {
        let events = vec![
            WorkerEvent::Ready {
                target_partitions: 4,
                available_parallelism: 4,
                cgroup_cpu_max: Some("250000 100000".into()),
                cgroup_memory_max: Some("8589934592".into()),
            },
            WorkerEvent::RoundStart {
                round: 0,
                phase: "cold".into(),
            },
            WorkerEvent::Query {
                round: 0,
                qid: 6,
                plan_ms: Some(12.5),
                exec_ms: Some(4500.25),
                wall_ms: 4512.75,
                result_set: Some(ResultSet::new(
                    vec![ColumnType::Numeric],
                    vec![vec![Cell::Value("123141078.2283".into())]],
                )),
                error: None,
            },
            WorkerEvent::RoundEnd { round: 0 },
        ];

        for ev in &events {
            let line = serde_json::to_string(ev).map_err(|e| BenchError::Json(e.to_string()))?;
            assert!(!line.contains('\n'));
            let parsed: WorkerEvent =
                serde_json::from_str(&line).map_err(|e| BenchError::Json(e.to_string()))?;
            assert_eq!(&parsed, ev);
        }
        Ok(())
    }
}
