use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use rdl_common::VersionsLock;
use rdl_init::{TPCH_SF01_LINEITEM_ROWS, TPCH_SF1_LINEITEM_ROWS};
use serde::Deserialize;

const README_MD: &str = include_str!("../../../README.md");
const README_ZH_MD: &str = include_str!("../../../README_ZH.md");

const TPCH_TABLES: [&str; 8] = [
    "region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem",
];

#[test]
fn arroyo_and_both_fail_immediately_with_exit_code_2() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let credentials = rdl_common::generate_credentials()?;
    let root = env::temp_dir().join(format!(
        "rdl-arroyo-reject-{}",
        credentials["RUSTFS_ACCESS_KEY"].to_lowercase()
    ));
    fs::create_dir_all(root.join("deploy"))?;
    fs::copy(
        repo.join("deploy/compose.yaml"),
        root.join("deploy/compose.yaml"),
    )?;
    fs::copy(repo.join("versions.lock"), root.join("versions.lock"))?;

    let check = (|| -> Result<()> {
        for mode in ["arroyo", "both"] {
            let output = Command::new(env!("CARGO_BIN_EXE_rdl"))
                .current_dir(&root)
                .arg("--project-dir")
                .arg(&root)
                .args(["up", "--stream", mode])
                .output()
                .with_context(|| format!("run rdl up --stream {mode}"))?;
            ensure!(
                output.status.code() == Some(2),
                "expected exit code 2 for --stream {mode}, got {:?}",
                output.status.code()
            );
            let stderr = String::from_utf8_lossy(&output.stderr);
            ensure!(
                stderr.contains("Arroyo 推迟到 v1.1") && stderr.contains("docs/reports/T10.md"),
                "unexpected stderr for --stream {mode}: {stderr}"
            );
            ensure!(
                !root.join("deploy/.env").exists(),
                "rdl up --stream {mode} must not create deploy/.env or start containers"
            );
        }
        Ok(())
    })();

    let _ = fs::remove_dir_all(&root);
    check
}

#[test]
fn readme_covers_quickstart_security_and_arroyo_deferral() -> Result<()> {
    for required in [
        "16 GB",
        "cargo install --path crates/rdl-cli",
        "rdl up",
        "rdl sql",
        "rdl down",
        "PowerShell",
        "bash",
        "authentication is disabled",
        "Arroyo",
        "v1.1",
        "docs/reports/T10.md",
    ] {
        ensure!(
            README_MD.contains(required),
            "README.md missing required section/text: {required}"
        );
    }
    for required in [
        "16 GB",
        "cargo install --path crates/rdl-cli",
        "rdl up",
        "rdl sql",
        "rdl down",
        "PowerShell",
        "bash",
        "鉴权已关闭",
        "Arroyo",
        "v1.1",
        "docs/reports/T10.md",
    ] {
        ensure!(
            README_ZH_MD.contains(required),
            "README_ZH.md missing required section/text: {required}"
        );
    }
    Ok(())
}

fn rdl_raw(root: &Path, compactor_context: &Path, args: &[&str]) -> Result<Output> {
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
    command.output().context("execute rdl binary")
}

fn rdl(root: &Path, compactor_context: &Path, args: &[&str]) -> Result<Output> {
    let output = rdl_raw(root, compactor_context, args)?;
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

fn query_count(root: &Path, compactor_context: &Path, table: &str) -> Result<i64> {
    let sql = format!("select count(*) as cnt from {table}");
    let output = rdl(
        root,
        compactor_context,
        &["sql", "--format", "json", "-e", &sql],
    )?;
    let stdout = String::from_utf8(output.stdout)?;
    let rows: Vec<CountRow> = serde_json::from_str(stdout.trim())
        .with_context(|| format!("parse count json for {table}: {stdout}"))?;
    ensure!(
        rows.len() == 1,
        "expected 1 count row for {table}, got {}",
        rows.len()
    );
    Ok(rows[0].cnt)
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

fn dump_compose_logs(root: &Path, compactor_context: &Path, rw_image: &str, test_name: &str) {
    let Ok(base_dir) = env::var("RDL_IT_LOG_DIR") else {
        return;
    };
    if base_dir.trim().is_empty() {
        return;
    }
    let dir = PathBuf::from(base_dir).join(test_name);
    if fs::create_dir_all(&dir).is_err() {
        return;
    }
    let env_file = root.join("deploy/.env");
    if !env_file.is_file() {
        return;
    }
    let compose_args = |extra: &[&str]| -> Command {
        let mut cmd = Command::new("docker");
        cmd.current_dir(root)
            .env("RISINGWAVE_IMAGE", rw_image)
            .env("RDL_COMPACTOR_CONTEXT", compactor_context)
            .args(["compose", "--project-directory"])
            .arg(root)
            .arg("--env-file")
            .arg(&env_file)
            .args([
                "-f",
                "deploy/compose.yaml",
                "-f",
                "deploy/compose.risingwave.yaml",
                "-f",
                "deploy/compose.compaction.yaml",
                "--profile",
                "*",
            ])
            .args(extra);
        cmd
    };

    if let Ok(ps) = compose_args(&["ps", "--all"]).output() {
        let _ = fs::write(dir.join("compose-ps.txt"), ps.stdout);
    }
    if let Ok(logs) = compose_args(&["logs", "--no-color", "--timestamps"]).output() {
        let _ = fs::write(dir.join("compose-logs.txt"), logs.stdout);
        if !logs.stderr.is_empty() {
            let _ = fs::write(dir.join("compose-logs.stderr.txt"), logs.stderr);
        }
    }
}

fn parse_bool_env(name: &str, default: bool) -> Result<bool> {
    match env::var(name) {
        Ok(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(true),
            "false" | "0" | "no" => Ok(false),
            other => anyhow::bail!("invalid boolean '{other}' for {name}"),
        },
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => anyhow::bail!("{name} must be valid Unicode"),
    }
}

/// End-to-end G2 acceptance test.
///
/// Defaults to the full local/rdl-dev target command:
///   `rdl up --stream risingwave --compaction --seed tpch-sf1`
///
/// In CI, `RDL_IT_E2E_SEED=tpch-sf0.1` and `RDL_IT_E2E_COMPACTION=false` keep the job
/// well within the 30-minute timeout while exercising init, RisingWave streaming, seeding,
/// step-8 smoke checks, DataFusion SQL queries, and idempotent second `rdl up`.
#[test]
#[ignore = "requires Docker Compose; run under /tmp/rdl-docker.lock"]
fn it_e2e() -> Result<()> {
    let seed = env::var("RDL_IT_E2E_SEED").unwrap_or_else(|_| "tpch-sf1".to_owned());
    let expected_lineitem_rows: i64 = match seed.as_str() {
        "tpch-sf1" => i64::try_from(TPCH_SF1_LINEITEM_ROWS)?,
        "tpch-sf0.1" => i64::try_from(TPCH_SF01_LINEITEM_ROWS)?,
        other => anyhow::bail!("unsupported RDL_IT_E2E_SEED '{other}'"),
    };
    let with_compaction = parse_bool_env("RDL_IT_E2E_COMPACTION", true)?;
    let max_secs: f64 = env::var("RDL_IT_E2E_MAX_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300.0);

    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let lock = VersionsLock::read(&repo)?;
    let rw_image = lock.image("risingwave")?.to_owned();
    let compactor_context = repo.join("compactor").canonicalize()?;
    let root = prepare_temp_project(&repo, "rdl-e2e")?;

    let mut up_args = vec!["up", "--stream", "risingwave"];
    if with_compaction {
        up_args.push("--compaction");
    }
    up_args.extend(["--seed", seed.as_str(), "--timeout", "180"]);

    let verification = (|| -> Result<()> {
        // 1. Fresh end-to-end `rdl up`.
        let started = Instant::now();
        let first_out = String::from_utf8(rdl(&root, &compactor_context, &up_args)?.stdout)?;
        let first_elapsed = started.elapsed().as_secs_f64();
        println!(
            "Fresh `rdl {}` finished in {first_elapsed:.1}s:\n{first_out}",
            up_args.join(" ")
        );

        ensure!(
            first_out.contains("就绪") && first_out.contains("Ready in"),
            "missing ready banner in output:\n{first_out}"
        );
        ensure!(
            first_out.contains("冒烟检查：Verified"),
            "missing step-8 smoke check confirmation:\n{first_out}"
        );
        ensure!(
            first_out.contains("初始化 RisingWave 流作业：Created"),
            "expected RisingWave stream job to be Created:\n{first_out}"
        );
        ensure!(
            first_out.contains(&format!(
                "demo.lineitem: Created, {expected_lineitem_rows} rows"
            )),
            "expected demo.lineitem Created progress line:\n{first_out}"
        );
        if with_compaction {
            ensure!(
                first_out.contains("compactor=running"),
                "expected compactor daemon liveness check in smoke output:\n{first_out}"
            );
            ensure!(
                first_out.contains("enable_compaction = 'false'"),
                "expected RisingWave built-in compaction disabled confirmation:\n{first_out}"
            );
        }

        // 2. Verify DataFusion queries on both batch TPC-H and streaming RisingWave tables.
        let lineitem_count = query_count(&root, &compactor_context, "demo.lineitem")?;
        ensure!(
            lineitem_count == expected_lineitem_rows,
            "DataFusion demo.lineitem count mismatch: expected {expected_lineitem_rows}, got {lineitem_count}"
        );
        let orders_rw_count = query_count(&root, &compactor_context, "demo.orders_rw")?;
        ensure!(
            orders_rw_count > 0,
            "expected demo.orders_rw to contain streamed rows, got {orders_rw_count}"
        );
        println!(
            "DataFusion verified demo.lineitem={lineitem_count}, demo.orders_rw={orders_rw_count}"
        );

        // 3. Verify `rdl status` reports services and warehouse tables.
        let status_out = String::from_utf8(rdl(&root, &compactor_context, &["status"])?.stdout)?;
        for expected in [
            "rustfs\trunning\thealthy",
            "postgres\trunning\thealthy",
            "lakekeeper\trunning\thealthy",
            "risingwave-frontend\trunning",
            "Warehouse lake: exists",
            "lake.demo tables: 9",
        ] {
            ensure!(
                status_out.contains(expected),
                "rdl status missing '{expected}':\n{status_out}"
            );
        }
        if with_compaction {
            ensure!(
                status_out.contains("compactor\trunning"),
                "rdl status missing running compactor:\n{status_out}"
            );
        }

        // 4. Second `rdl up` must be idempotent: no re-seeding, no duplicate stream jobs, .env preserved.
        let env_before = fs::read(root.join("deploy/.env"))?;
        let second_started = Instant::now();
        let second_out = String::from_utf8(rdl(&root, &compactor_context, &up_args)?.stdout)?;
        println!(
            "Second `rdl {}` finished in {:.1}s:\n{second_out}",
            up_args.join(" "),
            second_started.elapsed().as_secs_f64()
        );
        ensure!(
            env_before == fs::read(root.join("deploy/.env"))?,
            "second `rdl up` modified deploy/.env"
        );
        ensure!(
            second_out.contains("初始化 RisingWave 流作业：AlreadyExists"),
            "second `rdl up` must report AlreadyExists for RisingWave job:\n{second_out}"
        );
        for table in TPCH_TABLES {
            let skipped = format!("demo.{table}: Skipped,");
            ensure!(
                second_out.contains(&skipped),
                "second `rdl up` must skip demo.{table}:\n{second_out}"
            );
        }
        ensure!(
            second_out.contains("冒烟检查：Verified") && second_out.contains("就绪"),
            "second `rdl up` must pass smoke check and print 就绪:\n{second_out}"
        );
        let lineitem_after = query_count(&root, &compactor_context, "demo.lineitem")?;
        ensure!(
            lineitem_after == expected_lineitem_rows,
            "second `rdl up` changed demo.lineitem row count: {lineitem_after} != {expected_lineitem_rows}"
        );

        // 5. Enforce G2 timing budget (default <= 300s).
        ensure!(
            first_elapsed <= max_secs,
            "G2 timing exceeded: fresh `rdl up` took {first_elapsed:.1}s (limit {max_secs:.1}s)"
        );

        Ok(())
    })();

    if verification.is_err() {
        dump_compose_logs(&root, &compactor_context, &rw_image, "it_e2e");
    }

    let cleanup = rdl(&root, &compactor_context, &["down", "--volumes", "--yes"]);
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
