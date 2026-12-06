use std::{
    env, fs,
    path::Path,
    process::{Command, Output},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use iceberg::{Catalog, TableIdent};
use rdl_common::{Config, VersionsLock};
use serde::Deserialize;

const VERSIONS_LOCK: &str = include_str!("../../../versions.lock");
const COMPOSE_RW: &str = include_str!("../../../deploy/compose.risingwave.yaml");
const ORDERS_SQL: &str = include_str!("../../../deploy/sql/risingwave/orders.sql");

const RW_SERVICES: [&str; 4] = [
    "risingwave-meta",
    "risingwave-compute",
    "risingwave-compactor",
    "risingwave-frontend",
];

#[test]
fn risingwave_compose_and_sql_match_requirements() -> Result<()> {
    let lock = VersionsLock::parse(VERSIONS_LOCK)?;
    let rw_image = lock.image("risingwave")?;
    ensure!(
        COMPOSE_RW.contains(rw_image),
        "deploy/compose.risingwave.yaml must pin the risingwave digest from versions.lock"
    );
    for expected in [
        "profiles: [risingwave]",
        "risingwave-meta:",
        "risingwave-compute:",
        "risingwave-compactor:",
        "risingwave-frontend:",
        "RW_SQL_DATABASE: risingwave_meta",
        "RW_STATE_STORE: \"hummock+s3://stream-state\"",
        "RW_DATA_DIRECTORY: risingwave",
        "RW_IS_FORCE_PATH_STYLE: \"true\"",
        "\"127.0.0.1:4566:4566\"",
    ] {
        ensure!(
            COMPOSE_RW.contains(expected),
            "deploy/compose.risingwave.yaml missing expected entry: {expected}"
        );
    }
    for line in COMPOSE_RW.lines() {
        let trimmed = line.trim();
        if let Some(port_mapping) = trimmed.strip_prefix("- \"")
            && port_mapping.contains(':')
            && port_mapping.ends_with('"')
            && port_mapping
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit())
        {
            ensure!(
                port_mapping.starts_with("127.0.0.1:"),
                "host port must bind only to 127.0.0.1: {trimmed}"
            );
        }
    }

    for expected in [
        "order_id",
        "customer_id",
        "amount",
        "status",
        "ts",
        "datagen.rows.per.second = '100'",
        "fields.order_id.end = '1000000000000'",
        "catalog.type = 'rest'",
        "catalog.uri = 'http://lakekeeper:8181/catalog'",
        "warehouse.path = 'lake'",
        "database.name = 'demo'",
        "table.name = 'orders_rw'",
        "commit_checkpoint_interval = 60",
        "enable_compaction = 'false'",
    ] {
        ensure!(
            ORDERS_SQL.contains(expected),
            "deploy/sql/risingwave/orders.sql missing expected entry: {expected}"
        );
    }
    Ok(())
}

fn rdl(root: &Path, args: &[&str]) -> Result<Output> {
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
    ] {
        command.env_remove(key);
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

#[derive(Deserialize)]
struct CountRow {
    cnt: i64,
}

fn query_row_count(root: &Path) -> Result<i64> {
    let output = rdl(
        root,
        &[
            "sql",
            "--format",
            "json",
            "-e",
            "select count(*) as cnt from demo.orders_rw",
        ],
    )?;
    let stdout = String::from_utf8(output.stdout)?;
    let rows: Vec<CountRow> = serde_json::from_str(stdout.trim())
        .with_context(|| format!("parse count json: {stdout}"))?;
    ensure!(rows.len() == 1, "expected 1 count row, got {}", rows.len());
    Ok(rows[0].cnt)
}

async fn count_snapshots(root: &Path) -> Result<usize> {
    let config = Config::from_project(root)?;
    let catalog = rdl_sql::connect_catalog(&config).await?;
    let ident = TableIdent::from_strs([config.namespace.as_str(), "orders_rw"])?;
    let table = catalog.load_table(&ident).await?;
    Ok(table.metadata().snapshots().count())
}

async fn assert_rustfs_state_store_populated(root: &Path) -> Result<usize> {
    let config = Config::from_project(root)?;
    let s3 = config.s3();
    let response = s3
        .list_objects_v2()
        .bucket("stream-state")
        .prefix("risingwave/")
        .send()
        .await
        .context("list objects in RustFS stream-state/risingwave/")?;
    let count = response.contents().len();
    ensure!(
        count > 0,
        "expected RisingWave Hummock objects in RustFS stream-state/risingwave/, found 0"
    );
    Ok(count)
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
    ensure!(
        ids_output.status.success(),
        "docker ps failed: {}",
        String::from_utf8_lossy(&ids_output.stderr)
    );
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

fn compose_restart_risingwave(root: &Path, rw_image: &str) -> Result<()> {
    let mut command = Command::new("docker");
    command
        .current_dir(root)
        .env("RISINGWAVE_IMAGE", rw_image)
        .args(["compose", "--project-directory"])
        .arg(root)
        .arg("--env-file")
        .arg(root.join("deploy/.env"))
        .args([
            "-f",
            "deploy/compose.yaml",
            "-f",
            "deploy/compose.risingwave.yaml",
            "--profile",
            "risingwave",
            "restart",
        ])
        .args(RW_SERVICES);
    let output = command.output().context("restart RisingWave containers")?;
    ensure!(
        output.status.success(),
        "docker compose restart failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker Compose and ~12 min runtime; run under /tmp/rdl-docker.lock"]
async fn it_stream_rw() -> Result<()> {
    let total_minutes: u64 = env::var("RDL_IT_STREAM_RW_MINUTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);
    let sample_interval_secs: u64 = env::var("RDL_IT_STREAM_RW_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(120);
    let min_snapshots: usize = if total_minutes >= 10 { 8 } else { 2 };

    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let lock = VersionsLock::read(&repo)?;
    let rw_image = lock.image("risingwave")?.to_owned();
    let credentials = rdl_common::generate_credentials()?;
    let root = env::temp_dir().join(format!(
        "rdl-rw-{}",
        credentials["RUSTFS_ACCESS_KEY"].to_lowercase()
    ));
    fs::create_dir_all(root.join("deploy/sql/risingwave"))?;
    fs::copy(repo.join("versions.lock"), root.join("versions.lock"))?;
    fs::copy(
        repo.join("deploy/compose.yaml"),
        root.join("deploy/compose.yaml"),
    )?;
    fs::copy(
        repo.join("deploy/compose.risingwave.yaml"),
        root.join("deploy/compose.risingwave.yaml"),
    )?;
    fs::copy(
        repo.join("deploy/sql/risingwave/orders.sql"),
        root.join("deploy/sql/risingwave/orders.sql"),
    )?;

    let verification: Result<()> = async {
        let started = Instant::now();
        let first = String::from_utf8(
            rdl(&root, &["up", "--stream", "risingwave", "--timeout", "180"])?.stdout,
        )?;
        println!(
            "Fresh `rdl up --stream risingwave` in {:.1}s:\n{first}",
            started.elapsed().as_secs_f64()
        );
        ensure!(
            first.contains("初始化 RisingWave 流作业：Created"),
            "expected RisingWave stream step to report Created:\n{first}"
        );

        let second = String::from_utf8(
            rdl(&root, &["up", "--stream", "risingwave", "--timeout", "180"])?.stdout,
        )?;
        println!("Repeated `rdl up --stream risingwave`:\n{second}");
        ensure!(
            second.contains("初始化 RisingWave 流作业：AlreadyExists"),
            "repeated up must report AlreadyExists for RisingWave stream step:\n{second}"
        );

        let samples = ((total_minutes * 60) / sample_interval_secs).max(1);
        let initial_count = query_row_count(&root)?;
        let initial_snaps = count_snapshots(&root).await?;
        println!(
            "[initial] demo.orders_rw count = {initial_count}, snapshots = {initial_snaps}"
        );
        let mut prev_count = initial_count;
        let mut prev_snaps = initial_snaps;
        let observe_start = Instant::now();
        for idx in 1..=samples {
            tokio::time::sleep(Duration::from_secs(sample_interval_secs)).await;
            let count = query_row_count(&root)?;
            let snaps = count_snapshots(&root).await?;
            println!(
                "[sample {idx}/{samples} @ {:.0}s] demo.orders_rw count = {count}, snapshots = {snaps}",
                observe_start.elapsed().as_secs_f64()
            );
            ensure!(
                count > prev_count,
                "expected row count to grow strictly (prev={prev_count}, current={count})"
            );
            ensure!(
                snaps > prev_snaps,
                "expected snapshot count to grow strictly (prev={prev_snaps}, current={snaps})"
            );
            prev_count = count;
            prev_snaps = snaps;
        }

        // Also run the exact table-format acceptance command at least once.
        let table_out = String::from_utf8(
            rdl(&root, &["sql", "-e", "select count(*) from demo.orders_rw"])?.stdout,
        )?;
        println!("`rdl sql -e \"select count(*) from demo.orders_rw\"`:\n{table_out}");

        let state_objects = assert_rustfs_state_store_populated(&root).await?;
        println!("RustFS stream-state/risingwave/ objects: {state_objects}");

        let final_snapshots = count_snapshots(&root).await?;
        println!("Snapshots before restart: {final_snapshots}");
        ensure!(
            final_snapshots >= min_snapshots,
            "expected >= {min_snapshots} snapshots, found {final_snapshots}"
        );

        let project = root
            .file_name()
            .context("project name")?
            .to_string_lossy()
            .into_owned();
        let stats = docker_stats_snapshot(&project)?;
        println!("=== docker stats snapshot ===\n{stats}");

        // Restart all four RisingWave containers and verify recovery without row-count regression.
        let count_before_restart = query_row_count(&root)?;
        println!("Restarting all RisingWave containers (count before restart = {count_before_restart})...");
        compose_restart_risingwave(&root, &rw_image)?;

        let post_restart_immediate = query_row_count(&root)?;
        ensure!(
            post_restart_immediate >= count_before_restart,
            "row count regressed after restart ({post_restart_immediate} < {count_before_restart})"
        );

        let recovery_deadline = Instant::now() + Duration::from_secs(210);
        let mut recovered_count = post_restart_immediate;
        while Instant::now() < recovery_deadline {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let current = query_row_count(&root)?;
            ensure!(
                current >= recovered_count,
                "row count regressed during recovery ({current} < {recovered_count})"
            );
            recovered_count = current;
            if recovered_count > count_before_restart {
                println!(
                    "RisingWave recovered after restart: count grew from {count_before_restart} to {recovered_count}"
                );
                break;
            }
        }
        ensure!(
            recovered_count > count_before_restart,
            "RisingWave did not commit new rows within 210s after container restart (stuck at {recovered_count})"
        );

        Ok(())
    }
    .await;

    if verification.is_err()
        && let Ok(log_dir) = env::var("RDL_IT_LOG_DIR")
        && !log_dir.trim().is_empty()
    {
        let dir = std::path::PathBuf::from(log_dir).join("it_stream_rw");
        if fs::create_dir_all(&dir).is_ok() {
            let mut cmd = Command::new("docker");
            cmd.current_dir(&root)
                .env("RISINGWAVE_IMAGE", &rw_image)
                .args(["compose", "--project-directory"])
                .arg(&root)
                .arg("--env-file")
                .arg(root.join("deploy/.env"))
                .args([
                    "-f",
                    "deploy/compose.yaml",
                    "-f",
                    "deploy/compose.risingwave.yaml",
                    "--profile",
                    "risingwave",
                    "logs",
                    "--no-color",
                    "--timestamps",
                ]);
            if let Ok(logs) = cmd.output() {
                let _ = fs::write(dir.join("compose-logs.txt"), logs.stdout);
            }
        }
    }

    let cleanup = rdl(&root, &["down", "--volumes", "--yes"]);
    let volumes = Command::new("docker")
        .args([
            "volume",
            "ls",
            "--filter",
            &format!(
                "label=com.docker.compose.project={}",
                root.file_name().context("project name")?.to_string_lossy()
            ),
            "--format",
            "{{.Name}}",
        ])
        .output()?;
    let remove = fs::remove_dir_all(&root);

    verification?;
    cleanup?;
    ensure!(
        volumes.status.success() && volumes.stdout.is_empty(),
        "named volumes remained after down"
    );
    remove?;
    Ok(())
}
