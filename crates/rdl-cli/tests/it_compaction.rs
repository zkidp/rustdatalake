use std::{
    collections::HashSet,
    env, fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use iceberg::{Catalog, TableIdent, spec::Operation};
use rdl_common::{Config, VersionsLock};
use rdl_sql::arrow::array::{Array, Float64Array};
use serde::Deserialize;

const ROOT_CARGO_TOML: &str = include_str!("../../../Cargo.toml");
const ROOT_TOOLCHAIN: &str = include_str!("../../../rust-toolchain.toml");
const VERSIONS_LOCK: &str = include_str!("../../../versions.lock");
const COMPACTOR_CARGO_TOML: &str = include_str!("../../../compactor/Cargo.toml");
const COMPACTOR_TOOLCHAIN: &str = include_str!("../../../compactor/rust-toolchain.toml");
const COMPACTOR_DOCKERFILE: &str = include_str!("../../../compactor/Dockerfile");
const COMPOSE_COMPACTION: &str = include_str!("../../../deploy/compose.compaction.yaml");

#[test]
fn compactor_isolation_and_compose_match_requirements() -> Result<()> {
    // 1. Main workspace and toolchain must remain isolated from compactor/.
    ensure!(
        !ROOT_CARGO_TOML.contains("compactor"),
        "compactor/ must not be added to the main Cargo workspace"
    );
    ensure!(
        ROOT_TOOLCHAIN.contains("channel = \"1.100.1\""),
        "main rust-toolchain.toml must remain pinned to 1.100.1"
    );
    ensure!(
        COMPACTOR_CARGO_TOML.contains("[workspace]"),
        "compactor/Cargo.toml must declare its own [workspace] to stay isolated"
    );
    ensure!(
        COMPACTOR_TOOLCHAIN.contains("channel = \"nightly-2026-03-05\""),
        "compactor/rust-toolchain.toml must pin nightly-2026-03-05"
    );
    ensure!(
        VERSIONS_LOCK.contains("65998fee970e1f4745c32655f39818bae9b8ceb5")
            && COMPACTOR_CARGO_TOML.contains("65998fee970e1f4745c32655f39818bae9b8ceb5"),
        "compactor/Cargo.toml must pin iceberg-compaction-core to the exact rev in versions.lock"
    );

    // 2. Dockerfile and compose.compaction.yaml must pin the exact base digests in versions.lock.
    let lock = VersionsLock::parse(VERSIONS_LOCK)?;
    let builder = lock.image("compactor_builder")?;
    let runtime = lock.image("compactor_runtime")?;
    ensure!(
        COMPACTOR_DOCKERFILE.contains(builder) && COMPACTOR_DOCKERFILE.contains(runtime),
        "compactor/Dockerfile must pin compactor_builder and compactor_runtime digests from versions.lock"
    );
    ensure!(
        COMPOSE_COMPACTION.contains(builder) && COMPOSE_COMPACTION.contains(runtime),
        "deploy/compose.compaction.yaml must pin compactor_builder and compactor_runtime digests from versions.lock"
    );

    for expected in [
        "profiles: [compaction]",
        "build:",
        "RDL_S3_ENDPOINT: ${RDL_S3_ENDPOINT:-http://rustfs:9000}",
        "RDL_COMPACTION_TARGET_FILE_SIZE: ${RDL_COMPACTION_TARGET_FILE_SIZE:-128MB}",
        "RDL_COMPACTION_MIN_FILES: ${RDL_COMPACTION_MIN_FILES:-20}",
        "RDL_COMPACTION_INTERVAL_SECS: ${RDL_COMPACTION_INTERVAL_SECS:-600}",
        "RDL_COMPACTION_TABLE_PATTERN: ${RDL_COMPACTION_TABLE_PATTERN:-demo.orders_*}",
        "RDL_COMPACTION_MAX_RETRIES: ${RDL_COMPACTION_MAX_RETRIES:-3}",
    ] {
        ensure!(
            COMPOSE_COMPACTION.contains(expected),
            "deploy/compose.compaction.yaml missing expected entry: {expected}"
        );
    }
    ensure!(
        !COMPOSE_COMPACTION.contains("ports:"),
        "compactor service must not expose host ports"
    );
    Ok(())
}

fn rdl(
    root: &Path,
    compactor_context: &Path,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> Result<Output> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rdl"));
    command
        .current_dir(root)
        .arg("--project-dir")
        .arg(root)
        .args(args);
    for key in [
        "RDL_ENV_FILE",
        "RUSTFS_ACCESS_KEY",
        "RUSTFS_SECRET_KEY",
        "RDL_S3_ENDPOINT",
        "RDL_LAKEKEEPER_URL",
        "RDL_WAREHOUSE_S3_ENDPOINT",
        "RDL_WAREHOUSE",
        "RDL_NAMESPACE",
        "RDL_RISINGWAVE_ADDR",
        "RDL_RISINGWAVE_ENABLE_COMPACTION",
        "RDL_COMPACTION_TARGET_FILE_SIZE",
        "RDL_COMPACTION_MIN_FILES",
        "RDL_COMPACTION_INTERVAL_SECS",
        "RDL_COMPACTION_TABLE_PATTERN",
        "RDL_COMPACTION_CREDENTIAL_MODE",
    ] {
        command.env_remove(key);
    }
    command.env("RDL_COMPACTOR_CONTEXT", compactor_context);
    for (k, v) in extra_env {
        command.env(k, v);
    }
    let output = command.output().context("execute rdl binary")?;
    ensure!(
        output.status.success(),
        "rdl {args:?} failed ({}):\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output)
}

fn prepare_temp_project(repo: &Path, prefix: &str) -> Result<PathBuf> {
    let credentials = rdl_common::generate_credentials()?;
    let root = env::temp_dir().join(format!(
        "{prefix}-{}",
        credentials["RUSTFS_ACCESS_KEY"].to_lowercase()
    ));
    fs::create_dir_all(root.join("deploy/sql/risingwave"))?;
    fs::copy(repo.join("versions.lock"), root.join("versions.lock"))?;
    for rel in [
        "deploy/compose.yaml",
        "deploy/compose.risingwave.yaml",
        "deploy/compose.compaction.yaml",
        "deploy/sql/risingwave/orders.sql",
    ] {
        fs::copy(repo.join(rel), root.join(rel))?;
    }
    Ok(root)
}

#[derive(Clone, Debug)]
struct SnapshotMetrics {
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    operation: Operation,
    data_files: usize,
    row_count: i64,
    sum_amount: f64,
}

async fn measure_snapshot(
    table: &iceberg::table::Table,
    snapshot_id: i64,
) -> Result<SnapshotMetrics> {
    let snapshot = table
        .metadata()
        .snapshot_by_id(snapshot_id)
        .with_context(|| format!("snapshot {snapshot_id} not found"))?;
    let parent_snapshot_id = snapshot.parent_snapshot_id();
    let operation = snapshot.summary().operation.clone();

    let plan_scan = table.scan().snapshot_id(snapshot_id).build()?;
    let mut plan_stream = plan_scan.plan_files().await?;
    let mut data_files = 0usize;
    while plan_stream.try_next().await?.is_some() {
        data_files += 1;
    }

    let data_scan = table
        .scan()
        .snapshot_id(snapshot_id)
        .select(["amount"])
        .build()?;
    let mut batches = data_scan.to_arrow().await?;
    let mut row_count: i64 = 0;
    let mut sum_amount: f64 = 0.0;
    while let Some(batch) = batches.try_next().await? {
        row_count += batch.num_rows() as i64;
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("expected Float64Array for amount column")?;
        for idx in 0..col.len() {
            if !col.is_null(idx) {
                sum_amount += col.value(idx);
            }
        }
    }

    Ok(SnapshotMetrics {
        snapshot_id,
        parent_snapshot_id,
        operation,
        data_files,
        row_count,
        sum_amount,
    })
}

async fn load_orders_rw(root: &Path) -> Result<iceberg::table::Table> {
    let config = Config::from_project(root)?;
    let catalog = rdl_sql::connect_catalog(&config).await?;
    let ident = TableIdent::from_strs([config.namespace.as_str(), "orders_rw"])?;
    Ok(catalog.load_table(&ident).await?)
}

fn compose_logs(root: &Path, compactor_context: &Path, service: &str) -> Result<String> {
    let output = Command::new("docker")
        .current_dir(root)
        .env("RDL_COMPACTOR_CONTEXT", compactor_context)
        .args(["compose", "--project-directory"])
        .arg(root)
        .arg("--env-file")
        .arg(root.join("deploy/.env"))
        .args([
            "-f",
            "deploy/compose.yaml",
            "-f",
            "deploy/compose.risingwave.yaml",
            "-f",
            "deploy/compose.compaction.yaml",
            "--profile",
            "*",
            "logs",
            "--no-color",
            service,
        ])
        .output()
        .with_context(|| format!("fetch compose logs for {service}"))?;
    Ok(format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    ))
}

#[derive(Deserialize)]
struct AggRow {
    cnt: i64,
    total_amount: f64,
}

fn query_live_agg(root: &Path, compactor_context: &Path) -> Result<AggRow> {
    let output = rdl(
        root,
        compactor_context,
        &[
            "sql",
            "--format",
            "json",
            "-e",
            "select count(*) as cnt, sum(amount) as total_amount from demo.orders_rw",
        ],
        &[],
    )?;
    let stdout = String::from_utf8(output.stdout)?;
    let rows: Vec<AggRow> = serde_json::from_str(stdout.trim())
        .with_context(|| format!("parse sql agg json: {stdout}"))?;
    ensure!(rows.len() == 1, "expected 1 agg row, got {}", rows.len());
    rows.into_iter().next().context("missing agg row")
}

fn assert_amounts_match(label: &str, before: f64, after: f64) -> Result<()> {
    let diff = (before - after).abs();
    let tol = 1e-6_f64.max(before.abs() * 1e-12);
    ensure!(
        diff <= tol,
        "{label}: sum(amount) mismatch! before={before:.10}, after={after:.10}, diff={diff:.3e}"
    );
    Ok(())
}

fn docker_stats_snapshot(project: &str) -> Result<String> {
    let ids_output = Command::new("docker")
        .args([
            "ps",
            "-q",
            "--filter",
            &format!("label=com.docker.compose.project={project}"),
        ])
        .output()
        .context("list project containers for docker stats")?;
    let ids: Vec<String> = String::from_utf8(ids_output.stdout)?
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect();
    ensure!(!ids.is_empty(), "no running containers found for {project}");

    let mut command = Command::new("docker");
    command.args([
        "stats",
        "--no-stream",
        "--format",
        "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}",
    ]);
    command.args(&ids);
    let output = command.output().context("run docker stats")?;
    ensure!(
        output.status.success(),
        "docker stats failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?)
}

/// Acceptance test 1: stream writes for 30 min (configurable via RDL_IT_COMPACT_STREAM_SECS),
/// then run `rdl compact demo.orders_rw`, verify >=80% file reduction, exact count(*) and
/// sum(amount) preservation at the replace snapshot, and uninterrupted streaming.
#[tokio::test]
#[ignore = "requires Docker Compose and ~32 min runtime; run under /tmp/rdl-docker.lock"]
async fn it_compaction_run_once() -> Result<()> {
    let stream_secs: u64 = env::var("RDL_IT_COMPACT_STREAM_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1800);
    let min_reduction_pct: f64 = env::var("RDL_IT_COMPACT_MIN_REDUCTION_PCT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(80.0);

    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let compactor_context = repo.join("compactor").canonicalize()?;
    let root = prepare_temp_project(&repo, "rdl-cmp-once")?;

    let verification: Result<()> = async {
        let up_out = String::from_utf8(
            rdl(
                &root,
                &compactor_context,
                &["up", "--stream", "risingwave", "--timeout", "180"],
                &[],
            )?
            .stdout,
        )?;
        println!("`rdl up --stream risingwave`:\n{up_out}");

        println!("Waiting {stream_secs}s for RisingWave to accumulate small files in demo.orders_rw...");
        let wait_started = Instant::now();
        while wait_started.elapsed() < Duration::from_secs(stream_secs) {
            let remaining = Duration::from_secs(stream_secs).saturating_sub(wait_started.elapsed());
            tokio::time::sleep(remaining.min(Duration::from_secs(120))).await;
            if let Ok(table) = load_orders_rw(&root).await
                && let Some(snap) = table.metadata().current_snapshot()
                && let Ok(m) = measure_snapshot(&table, snap.snapshot_id()).await
            {
                println!(
                    "[accumulate @ {:.0}s] snapshot={} files={} rows={} sum_amount={:.2}",
                    wait_started.elapsed().as_secs_f64(),
                    m.snapshot_id,
                    m.data_files,
                    m.row_count,
                    m.sum_amount
                );
            }
        }

        let table_before = load_orders_rw(&root).await?;
        let before_snap = table_before
            .metadata()
            .current_snapshot()
            .context("demo.orders_rw has no snapshot before compaction")?
            .snapshot_id();
        let before_metrics = measure_snapshot(&table_before, before_snap).await?;
        println!(
            "BEFORE `rdl compact demo.orders_rw`: snapshot={} files={} rows={} sum_amount={:.6}",
            before_metrics.snapshot_id,
            before_metrics.data_files,
            before_metrics.row_count,
            before_metrics.sum_amount
        );

        let compact_started = Instant::now();
        let compact_out = String::from_utf8(
            rdl(
                &root,
                &compactor_context,
                &["compact", "demo.orders_rw"],
                &[],
            )?
            .stdout,
        )?;
        println!(
            "`rdl compact demo.orders_rw` finished in {:.2}s:\n{compact_out}",
            compact_started.elapsed().as_secs_f64()
        );

        let table_after = load_orders_rw(&root).await?;
        let replace_snap = table_after
            .metadata()
            .snapshots()
            .filter(|s| s.summary().operation == Operation::Replace)
            .max_by_key(|s| s.timestamp_ms())
            .context("no Iceberg Replace snapshot found after `rdl compact demo.orders_rw`")?;
        let replace_id = replace_snap.snapshot_id();
        let parent_id = replace_snap
            .parent_snapshot_id()
            .context("Replace snapshot missing parent_snapshot_id")?;

        let parent_metrics = measure_snapshot(&table_after, parent_id).await?;
        let replace_metrics = measure_snapshot(&table_after, replace_id).await?;
        let reduction_pct = (1.0 - (replace_metrics.data_files as f64 / parent_metrics.data_files as f64)) * 100.0;

        println!(
            "REPLACE SNAPSHOT CHECK:\n  parent snapshot={} files={} rows={} sum_amount={:.6}\n  replace snapshot={} files={} rows={} sum_amount={:.6}\n  file reduction={:.2}%",
            parent_metrics.snapshot_id,
            parent_metrics.data_files,
            parent_metrics.row_count,
            parent_metrics.sum_amount,
            replace_metrics.snapshot_id,
            replace_metrics.data_files,
            replace_metrics.row_count,
            replace_metrics.sum_amount,
            reduction_pct
        );

        ensure!(
            parent_metrics.row_count == replace_metrics.row_count,
            "DATA LOSS / ROW MISMATCH across compaction! parent_snap={} rows={} vs replace_snap={} rows={}",
            parent_metrics.snapshot_id,
            parent_metrics.row_count,
            replace_metrics.snapshot_id,
            replace_metrics.row_count
        );
        assert_amounts_match(
            "run-once compaction",
            parent_metrics.sum_amount,
            replace_metrics.sum_amount,
        )?;
        ensure!(
            reduction_pct >= min_reduction_pct,
            "expected >= {min_reduction_pct:.1}% file reduction, got {reduction_pct:.2}% ({} -> {})",
            parent_metrics.data_files,
            replace_metrics.data_files
        );

        // Verify RisingWave continued writing cleanly after compaction with no errors.
        let deadline = Instant::now() + Duration::from_secs(150);
        let mut grew = false;
        while Instant::now() < deadline {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let live = query_live_agg(&root, &compactor_context)?;
            if live.cnt > replace_metrics.row_count {
                println!(
                    "Streaming continued cleanly after compaction: count grew {} -> {} (sum_amount={:.2})",
                    replace_metrics.row_count, live.cnt, live.total_amount
                );
                grew = true;
                break;
            }
        }
        ensure!(
            grew,
            "RisingWave did not commit new rows within 150s after compaction"
        );

        let rw_compute_logs = compose_logs(&root, &compactor_context, "risingwave-compute")?;
        ensure!(
            !rw_compute_logs.contains("Failed to commit")
                && !rw_compute_logs.contains("Iceberg sink error"),
            "RisingWave compute logs reported sink errors:\n{rw_compute_logs}"
        );

        Ok(())
    }
    .await;

    let cleanup = rdl(
        &root,
        &compactor_context,
        &["down", "--volumes", "--yes"],
        &[],
    );
    let remove = fs::remove_dir_all(&root);
    verification?;
    cleanup?;
    remove?;
    Ok(())
}

/// Acceptance test 2: daemon mode running continuously for 1 hour (configurable via
/// RDL_IT_COMPACT_DAEMON_SECS), verifying `rdl up --stream risingwave --compaction` linkage,
/// zero failed commits, exact count(*)/sum(amount) on every Replace snapshot, and file count
/// staying near the configured threshold.
#[tokio::test]
#[ignore = "requires Docker Compose and ~62 min runtime; run under /tmp/rdl-docker.lock"]
async fn it_compaction_daemon() -> Result<()> {
    let daemon_secs: u64 = env::var("RDL_IT_COMPACT_DAEMON_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3600);
    let poll_secs: u64 = env::var("RDL_IT_COMPACT_POLL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(120);
    let interval_secs = env::var("RDL_IT_COMPACT_INTERVAL_SECS").unwrap_or_else(|_| "600".into());
    let min_files = env::var("RDL_IT_COMPACT_MIN_FILES").unwrap_or_else(|_| "20".into());
    let min_files_usize: usize = min_files
        .parse()
        .context("parse RDL_IT_COMPACT_MIN_FILES")?;

    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let compactor_context = repo.join("compactor").canonicalize()?;
    let root = prepare_temp_project(&repo, "rdl-cmp-daemon")?;

    let verification: Result<()> = async {
        let up_env = [
            ("RDL_COMPACTION_INTERVAL_SECS", interval_secs.as_str()),
            ("RDL_COMPACTION_MIN_FILES", min_files.as_str()),
        ];
        let up_out = String::from_utf8(
            rdl(
                &root,
                &compactor_context,
                &[
                    "up",
                    "--stream",
                    "risingwave",
                    "--compaction",
                    "--timeout",
                    "180",
                ],
                &up_env,
            )?
            .stdout,
        )?;
        println!("`rdl up --stream risingwave --compaction`:\n{up_out}");
        ensure!(
            up_out.contains("demo.orders_rw") && up_out.contains("enable_compaction = 'false'"),
            "rdl up --compaction must confirm and log RisingWave built-in compaction is disabled:\n{up_out}"
        );

        let started = Instant::now();
        let mut verified_replaces: HashSet<i64> = HashSet::new();
        let mut max_observed_files: usize = 0;
        let mut last_observed_files: usize = 0;

        while started.elapsed() < Duration::from_secs(daemon_secs) {
            let remaining = Duration::from_secs(daemon_secs).saturating_sub(started.elapsed());
            tokio::time::sleep(remaining.min(Duration::from_secs(poll_secs))).await;

            let Ok(table) = load_orders_rw(&root).await else {
                println!(
                    "[daemon @ {:.0}s] waiting for demo.orders_rw table creation...",
                    started.elapsed().as_secs_f64()
                );
                continue;
            };
            let Some(curr_snap) = table.metadata().current_snapshot() else {
                continue;
            };
            let curr = measure_snapshot(&table, curr_snap.snapshot_id()).await?;
            max_observed_files = max_observed_files.max(curr.data_files);
            last_observed_files = curr.data_files;

            let replace_ids: Vec<i64> = table
                .metadata()
                .snapshots()
                .filter(|s| s.summary().operation == Operation::Replace)
                .map(|s| s.snapshot_id())
                .collect();

            for rid in &replace_ids {
                if verified_replaces.insert(*rid) {
                    let rep = measure_snapshot(&table, *rid).await?;
                    let pid = rep
                        .parent_snapshot_id
                        .context("Replace snapshot missing parent_snapshot_id")?;
                    let par = measure_snapshot(&table, pid).await?;
                    println!(
                        "  [verified Replace snapshot {}] parent={} (files={}, rows={}, sum={:.4}) -> replace={} (files={}, rows={}, sum={:.4})",
                        rid,
                        par.snapshot_id,
                        par.data_files,
                        par.row_count,
                        par.sum_amount,
                        rep.snapshot_id,
                        rep.data_files,
                        rep.row_count,
                        rep.sum_amount
                    );
                    ensure!(
                        par.row_count == rep.row_count,
                        "DATA LOSS in daemon replace snapshot {rid}: parent {} vs replace {}",
                        par.row_count,
                        rep.row_count
                    );
                    assert_amounts_match("daemon replace", par.sum_amount, rep.sum_amount)?;
                }
            }

            println!(
                "[daemon @ {:.0}s] snapshot={} ({:?}) files={} rows={} sum_amount={:.2} verified_replaces={}",
                started.elapsed().as_secs_f64(),
                curr.snapshot_id,
                curr.operation,
                curr.data_files,
                curr.row_count,
                curr.sum_amount,
                verified_replaces.len()
            );
        }

        let compactor_logs = compose_logs(&root, &compactor_context, "compactor")?;
        println!("=== compactor logs ===\n{compactor_logs}");
        ensure!(
            !compactor_logs.contains("compaction failed")
                && !compactor_logs.contains("deferring to next cycle"),
            "compactor daemon reported failed commits during 1h run:\n{compactor_logs}"
        );
        ensure!(
            !verified_replaces.is_empty(),
            "expected at least 1 daemon compaction commit during run, found 0"
        );
        // With 1 file/min from RisingWave and 10 min interval + threshold N=20,
        // peak file count should remain near threshold (<= N + 12 files before a scheduled tick).
        let max_allowed = min_files_usize + 15;
        ensure!(
            max_observed_files <= max_allowed,
            "data file count drifted too far above threshold (max_observed={max_observed_files}, threshold={min_files_usize}, max_allowed={max_allowed}, last={last_observed_files})"
        );

        let project = root
            .file_name()
            .context("project name")?
            .to_string_lossy()
            .into_owned();
        let stats = docker_stats_snapshot(&project)?;
        println!("=== docker stats snapshot ===\n{stats}");

        Ok(())
    }
    .await;

    let cleanup = rdl(
        &root,
        &compactor_context,
        &["down", "--volumes", "--yes"],
        &[],
    );
    let remove = fs::remove_dir_all(&root);
    verification?;
    cleanup?;
    remove?;
    Ok(())
}
