use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use rdl_bench::{
    QUERY_TIMEOUT, QueryStatus, TPCH_QUERIES, compare_results, default_answers_dir,
    ensure_sf1_answer_with_client, from_arrow_batches, from_tpch_answer, load_query_sql,
};
use rdl_common::Config;
use rdl_loader::{Scale, WriteOptions};

const LOCK: &str = include_str!("../../../versions.lock");

struct QueryRow {
    query: String,
    status: QueryStatus,
    plan_ms: Option<f64>,
    exec_ms: Option<f64>,
}

#[test]
#[ignore = "requires Docker Compose, OpenSSL, and SF1 TPC-H reference answers"]
fn it_tpch() -> Result<()> {
    let mut stack = Stack::new()?;
    let config = stack.load_config()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let verification: Result<()> = (|| {
        stack.up()?;
        runtime.block_on(run_tpch_suite(&stack.repo, &config))
    })();

    let teardown = stack.down();
    verification?;
    teardown
}

async fn run_tpch_suite(repo: &Path, config: &Config) -> Result<()> {
    // 1. Initialize RustFS buckets, Lakekeeper bootstrap, warehouse, and namespace.
    rdl_init::step_buckets(config)
        .await
        .context("initialize RustFS buckets")?;
    rdl_init::step_bootstrap(config)
        .await
        .context("bootstrap Lakekeeper")?;
    rdl_init::step_warehouse(config)
        .await
        .context("ensure Lakekeeper warehouse")?;
    rdl_init::step_namespace(config)
        .await
        .context("ensure Iceberg namespace")?;

    // 2. Load TPC-H SF1 using rdl-loader before connecting DataFusion (IcebergCatalogProvider
    //    snapshots the table list at connection time).
    let reports = rdl_loader::write_tpch(
        config,
        Scale::Sf1,
        &config.namespace,
        WriteOptions::default(),
    )
    .await
    .context("seed TPC-H SF1 via rdl_loader::write_tpch")?;
    for report in &reports {
        println!(
            "seeded {}.{}: {:?}, {} rows ({:.2}s)",
            config.namespace,
            report.table,
            report.action,
            report.rows,
            report.elapsed.as_secs_f64()
        );
    }

    // 3. Ensure all 22 official SF1 reference answers exist and pass SHA-256 verification.
    let queries_dir = repo.join("bench/queries/tpch");
    let answers_dir = default_answers_dir(repo);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .context("build HTTP client for reference answers")?;
    let mut expected_sets = Vec::with_capacity(TPCH_QUERIES.len());
    for query in &TPCH_QUERIES {
        let answer_text = ensure_sf1_answer_with_client(&http, &answers_dir, query)
            .await
            .with_context(|| format!("prepare reference answer for {}", query.name))?;
        let expected = from_tpch_answer(&answer_text, query.columns)
            .with_context(|| format!("parse reference answer for {}", query.name))?;
        expected_sets.push(expected);
    }

    // 4. Connect DataFusion via rdl_sql::connect after seeding completes, then execute Q01..Q22.
    let ctx = rdl_sql::connect(config)
        .await
        .context("connect DataFusion to Lakekeeper")?;

    let mut rows = Vec::with_capacity(TPCH_QUERIES.len());
    for (query, expected) in TPCH_QUERIES.iter().zip(expected_sets.iter()) {
        let label = format!("Q{:02}", query.id);
        let sql =
            load_query_sql(&queries_dir, query).with_context(|| format!("load SQL for {label}"))?;

        let (status, plan_ms, exec_ms) =
            match tokio::time::timeout(QUERY_TIMEOUT, rdl_sql::run_query(&ctx, &sql)).await {
                Err(_) => (
                    QueryStatus::Fail {
                        error: format!("timed out after {}s", QUERY_TIMEOUT.as_secs()),
                    },
                    None,
                    None,
                ),
                Ok(Err(error)) => (
                    QueryStatus::Fail {
                        error: error.to_string(),
                    },
                    None,
                    None,
                ),
                Ok(Ok(result)) => {
                    let status = match from_arrow_batches(&result.batches) {
                        Ok(actual) => compare_results(expected, &actual, query.order),
                        Err(error) => QueryStatus::Fail {
                            error: error.to_string(),
                        },
                    };
                    (status, Some(result.plan_ms), Some(result.exec_ms))
                }
            };

        rows.push(QueryRow {
            query: label,
            status,
            plan_ms,
            exec_ms,
        });
    }

    // 5. Print the 22-row summary table unconditionally so failures/mismatches are fully visible.
    println!("| Query | Result | plan_ms | exec_ms |");
    println!("| --- | --- | ---: | ---: |");
    for row in &rows {
        let plan = row
            .plan_ms
            .map_or_else(|| "-".to_owned(), |v| format!("{v:.2}"));
        let exec = row
            .exec_ms
            .map_or_else(|| "-".to_owned(), |v| format!("{v:.2}"));
        println!(
            "| {} | {} | {} | {} |",
            row.query,
            row.status.label(),
            plan,
            exec
        );
    }

    let failures: Vec<&QueryRow> = rows.iter().filter(|r| !r.status.is_match()).collect();
    if !failures.is_empty() {
        eprintln!("\nNon-matching TPC-H queries ({}/22):", failures.len());
        for row in &failures {
            eprintln!("  {}: {}", row.query, row.status);
        }
        ensure!(
            failures.is_empty(),
            "G1 failed: {}/22 TPC-H SF1 queries did not MATCH",
            failures.len()
        );
    }

    Ok(())
}

struct Stack {
    repo: PathBuf,
    directory: PathBuf,
    project: String,
    needs_cleanup: bool,
}

impl Stack {
    fn new() -> Result<Self> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let random = Command::new("openssl")
            .args(["rand", "-hex", "86"])
            .output()
            .context("run openssl rand")?;
        ensure!(random.status.success(), "openssl rand failed");
        let random = std::str::from_utf8(&random.stdout)?.trim();
        ensure!(
            random.len() == 172 && random.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "invalid openssl rand output"
        );
        let project = format!("rdl-tpch-{}", &random[..16]);
        let directory = std::env::temp_dir().join(&project);
        fs::create_dir(&directory)?;
        let stack = Self {
            repo,
            directory,
            project,
            needs_cleanup: false,
        };
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut env = options.open(stack.env_path())?;
        for (key, component) in [
            ("RUSTFS_IMAGE", "rustfs"),
            ("POSTGRES_IMAGE", "postgres"),
            ("LAKEKEEPER_IMAGE", "lakekeeper"),
        ] {
            let prefix = format!("{component} = \"");
            let image = LOCK
                .lines()
                .find_map(|line| line.strip_prefix(&prefix)?.split('"').next())
                .with_context(|| format!("missing {component} image in versions.lock"))?;
            ensure!(image.contains("@sha256:"), "unpinned {component} image");
            writeln!(env, "{key}={image}")?;
        }
        writeln!(env, "POSTGRES_USER=rdl_tpch")?;
        writeln!(env, "POSTGRES_PASSWORD={}", &random[16..64])?;
        writeln!(env, "LAKEKEEPER__PG_ENCRYPTION_KEY={}", &random[64..112])?;
        writeln!(env, "RUSTFS_ACCESS_KEY={}", &random[112..132])?;
        writeln!(env, "RUSTFS_SECRET_KEY={}", &random[132..172])?;
        Ok(stack)
    }

    fn env_path(&self) -> PathBuf {
        self.directory.join(".env")
    }

    fn load_config(&self) -> Result<Config> {
        let previous = std::env::var_os("RDL_ENV_FILE");
        // SAFETY: `it_tpch` is the sole test in this integration test binary and calls
        // `load_config` before building its multi-threaded Tokio runtime.
        unsafe {
            std::env::set_var("RDL_ENV_FILE", self.env_path());
        }
        let result = Config::from_env().context("load test stack Config");
        // SAFETY: restoring the process environment on the single test thread.
        unsafe {
            match previous {
                Some(value) => std::env::set_var("RDL_ENV_FILE", value),
                None => std::env::remove_var("RDL_ENV_FILE"),
            }
        }
        result
    }

    fn compose(&self, args: &[&str]) -> Result<()> {
        let mut command = Command::new("docker");
        command
            .current_dir(&self.repo)
            .args(["compose", "--env-file"])
            .arg(self.env_path())
            .args(["-p", &self.project, "-f", "deploy/compose.yaml"])
            .args(args);
        for key in [
            "RUSTFS_IMAGE",
            "POSTGRES_IMAGE",
            "LAKEKEEPER_IMAGE",
            "POSTGRES_USER",
            "POSTGRES_PASSWORD",
            "LAKEKEEPER__PG_ENCRYPTION_KEY",
            "RUSTFS_ACCESS_KEY",
            "RUSTFS_SECRET_KEY",
        ] {
            command.env_remove(key);
        }
        let output = command.output().context("run Docker Compose")?;
        ensure!(
            output.status.success(),
            "docker compose {args:?} exited with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }

    fn up(&mut self) -> Result<()> {
        self.needs_cleanup = true;
        self.compose(&["up", "-d", "--wait", "--wait-timeout", "120"])
    }

    fn down(&mut self) -> Result<()> {
        self.needs_cleanup = false;
        let result = self.compose(&["down", "-v"]);
        if result.is_err() {
            eprintln!("docker compose down -v failed for project {}", self.project);
        }
        result
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        if self.needs_cleanup {
            let _ = self.down();
        }
        if let Err(error) = fs::remove_dir_all(&self.directory) {
            eprintln!("could not remove temporary test credentials: {error}");
        }
    }
}
