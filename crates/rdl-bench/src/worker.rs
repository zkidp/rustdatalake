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
    let ctx = rdl_sql::connect(config).await?;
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
        "/bench/queries/tpch",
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
