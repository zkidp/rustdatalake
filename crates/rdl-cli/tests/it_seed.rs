use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use rdl_common::Config;
use rdl_loader::Scale;
use reqwest::blocking::Client;
use serde_json::{Value, json};

const LOCK: &str = include_str!("../../../versions.lock");
const CATALOG: &str = "http://127.0.0.1:8181";
const SF01_EXPECTED: [(&str, u64); 8] = [
    ("region", 5),
    ("nation", 25),
    ("supplier", 1_000),
    ("customer", 15_000),
    ("part", 20_000),
    ("partsupp", 80_000),
    ("orders", 150_000),
    ("lineitem", 600_572),
];

#[test]
#[ignore = "requires Docker Compose and OpenSSL"]
fn it_seed() -> Result<()> {
    let mut stack = Stack::new()?;
    let verification: Result<()> = (|| {
        stack.up()?;
        let init = stack.rdl(&["init"])?;
        ensure!(
            init.status.success(),
            "rdl init failed: {}",
            String::from_utf8_lossy(&init.stderr)
        );

        // 1. Initial seed at SF0.1 into a custom namespace with explicit file size and codec.
        let created = stack.rdl(&[
            "seed",
            "tpch-sf1",
            "--scale",
            "0.1",
            "--namespace",
            "seed_it",
            "--target-file-size",
            "4MB",
            "--compression",
            "zstd",
        ])?;
        ensure!(
            created.status.success(),
            "initial rdl seed failed: {}",
            String::from_utf8_lossy(&created.stderr)
        );
        let created_out = std::str::from_utf8(&created.stdout)?;
        println!("initial seed:\n{created_out}");
        assert_seed_output(created_out, "seed_it", "Created")?;

        // 2. Verify all 8 tables via iceberg-rust scan (read_tpch_counts).
        let config = stack.load_config()?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let counts = runtime.block_on(rdl_loader::read_tpch_counts(&config, "seed_it"))?;
        ensure!(
            counts.as_slice() == SF01_EXPECTED.as_slice(),
            "unexpected Iceberg scan counts: {counts:?}"
        );

        // 3. Verify table properties, unpartitioned layout, and TPC-H schema via Lakekeeper REST.
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        let warehouse_id = lake_warehouse_id(&client)?;
        let lineitem = load_table_metadata(&client, &warehouse_id, "seed_it", "lineitem")?;
        let props = &lineitem["metadata"]["properties"];
        ensure!(props["rdl.loader.scale"] == "0.1", "unexpected scale prop");
        ensure!(
            props["rdl.loader.target-file-size-bytes"] == "4194304",
            "unexpected target-file-size-bytes prop"
        );
        ensure!(
            props["rdl.loader.compression"] == "zstd",
            "unexpected compression prop"
        );
        ensure!(
            lineitem["metadata"]["partition-specs"][0]["fields"] == json!([]),
            "expected unpartitioned table"
        );
        let fields = lineitem["metadata"]["schemas"][0]["fields"]
            .as_array()
            .context("missing schema fields")?;
        assert_field_type(fields, "l_quantity", "decimal(15, 2)")?;
        assert_field_type(fields, "l_extendedprice", "decimal(15, 2)")?;
        assert_field_type(fields, "l_shipdate", "date")?;

        // 4. Second run with matching scale must skip all 8 tables.
        let skipped = stack.rdl(&[
            "seed",
            "tpch-sf1",
            "--scale",
            "0.1",
            "--namespace",
            "seed_it",
        ])?;
        ensure!(
            skipped.status.success(),
            "idempotent rdl seed failed: {}",
            String::from_utf8_lossy(&skipped.stderr)
        );
        let skipped_out = std::str::from_utf8(&skipped.stdout)?;
        println!("second seed:\n{skipped_out}");
        assert_seed_output(skipped_out, "seed_it", "Skipped")?;

        // 5. Mismatched row count (requesting SF1 over SF0.1 without --replace) must fail with hint.
        let mismatch =
            stack.rdl(&["seed", "tpch-sf1", "--scale", "1", "--namespace", "seed_it"])?;
        ensure!(
            !mismatch.status.success(),
            "mismatched row count must fail without --replace"
        );
        let mismatch_err = String::from_utf8_lossy(&mismatch.stderr);
        ensure!(
            mismatch_err.contains("supplier") && mismatch_err.contains("--replace"),
            "mismatch error should name supplier and suggest --replace, got: {mismatch_err}"
        );

        // 6. --replace rebuilds all 8 tables and updates table properties.
        let replaced = stack.rdl(&[
            "seed",
            "tpch-sf1",
            "--scale",
            "0.1",
            "--namespace",
            "seed_it",
            "--replace",
            "--compression",
            "snappy",
        ])?;
        ensure!(
            replaced.status.success(),
            "replace rdl seed failed: {}",
            String::from_utf8_lossy(&replaced.stderr)
        );
        let replaced_out = std::str::from_utf8(&replaced.stdout)?;
        println!("replace seed:\n{replaced_out}");
        assert_seed_output(replaced_out, "seed_it", "Replaced")?;

        let counts_after = runtime.block_on(rdl_loader::read_tpch_counts(&config, "seed_it"))?;
        ensure!(
            counts_after.as_slice() == SF01_EXPECTED.as_slice(),
            "unexpected counts after --replace: {counts_after:?}"
        );
        let lineitem_after = load_table_metadata(&client, &warehouse_id, "seed_it", "lineitem")?;
        ensure!(
            lineitem_after["metadata"]["properties"]["rdl.loader.compression"] == "snappy",
            "expected compression property to update to snappy after --replace"
        );

        // 7. export_parquet produces all 8 non-empty Parquet files.
        let export_dir = stack.directory.join("parquet_export");
        rdl_loader::export_parquet(Scale::Sf01, &export_dir)?;
        for (table, _) in SF01_EXPECTED {
            let path = export_dir.join(format!("{table}.parquet"));
            let meta = fs::metadata(&path)
                .with_context(|| format!("missing exported parquet {}", path.display()))?;
            ensure!(meta.len() > 0, "exported {} is empty", path.display());
        }
        Ok(())
    })();
    let teardown = stack.down();
    verification?;
    teardown
}

fn assert_seed_output(stdout: &str, namespace: &str, expected_action: &str) -> Result<()> {
    let lines: Vec<_> = stdout.lines().collect();
    ensure!(
        lines.len() == SF01_EXPECTED.len(),
        "expected {} progress lines, got {}: {stdout}",
        SF01_EXPECTED.len(),
        lines.len()
    );
    for (line, (table, rows)) in lines.iter().zip(SF01_EXPECTED) {
        let prefix = format!("{namespace}.{table}: {expected_action}, {rows} rows (");
        ensure!(
            line.starts_with(&prefix),
            "expected line starting with '{prefix}', got '{line}'"
        );
    }
    Ok(())
}

fn assert_field_type(fields: &[Value], name: &str, expected_type: &str) -> Result<()> {
    let field = fields
        .iter()
        .find(|field| field["name"] == name)
        .with_context(|| format!("missing field {name}"))?;
    ensure!(
        field["type"] == expected_type,
        "field {name}: expected {expected_type}, got {}",
        field["type"]
    );
    Ok(())
}

fn lake_warehouse_id(client: &Client) -> Result<String> {
    let warehouses: Value = client
        .get(format!("{CATALOG}/management/v1/warehouse"))
        .send()?
        .error_for_status()?
        .json()?;
    let warehouse = warehouses["warehouses"]
        .as_array()
        .and_then(|list| list.iter().find(|entry| entry["name"] == "lake"))
        .context("lake warehouse missing")?;
    warehouse["warehouse-id"]
        .as_str()
        .map(str::to_owned)
        .context("missing warehouse-id")
}

fn load_table_metadata(
    client: &Client,
    warehouse_id: &str,
    namespace: &str,
    table: &str,
) -> Result<Value> {
    Ok(client
        .get(format!(
            "{CATALOG}/catalog/v1/{warehouse_id}/namespaces/{namespace}/tables/{table}"
        ))
        .send()?
        .error_for_status()?
        .json()?)
}

struct Stack {
    repo: PathBuf,
    directory: PathBuf,
    project: String,
    access: String,
    secret: String,
    needs_cleanup: bool,
}

impl Stack {
    fn new() -> Result<Self> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let random = Command::new("openssl")
            .args(["rand", "-hex", "86"])
            .output()?;
        ensure!(random.status.success(), "openssl rand failed");
        let random = std::str::from_utf8(&random.stdout)?.trim();
        ensure!(
            random.len() == 172 && random.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "invalid openssl rand output"
        );
        let project = format!("rdl-seed-{}", &random[..16]);
        let directory = std::env::temp_dir().join(&project);
        fs::create_dir(&directory)?;
        let stack = Self {
            repo,
            directory,
            project,
            access: random[112..132].to_owned(),
            secret: random[132..172].to_owned(),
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
            ensure!(image.contains("@sha256:"), "image missing digest");
            writeln!(env, "{key}={image}")?;
        }
        writeln!(env, "POSTGRES_USER=rdl_seed")?;
        writeln!(env, "POSTGRES_PASSWORD={}", &random[16..64])?;
        writeln!(env, "LAKEKEEPER__PG_ENCRYPTION_KEY={}", &random[64..112])?;
        writeln!(env, "RUSTFS_ACCESS_KEY={}", stack.access)?;
        writeln!(env, "RUSTFS_SECRET_KEY={}", stack.secret)?;
        Ok(stack)
    }

    fn env_path(&self) -> PathBuf {
        self.directory.join(".env")
    }

    fn load_config(&self) -> Result<Config> {
        let previous = std::env::var_os("RDL_ENV_FILE");
        // SAFETY: `it_seed` is the sole test in this integration test binary and calls
        // `load_config` before building its Tokio runtime.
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
        let result = command.output().context("run Docker Compose")?;
        ensure!(
            result.status.success(),
            "docker compose {args:?} exited with {}",
            result.status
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

    fn rdl(&self, args: &[&str]) -> Result<Output> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rdl"));
        command
            .current_dir(&self.repo)
            .env("RDL_ENV_FILE", self.env_path())
            .args(args);
        for key in [
            "RUSTFS_ACCESS_KEY",
            "RUSTFS_SECRET_KEY",
            "RDL_S3_ENDPOINT",
            "RDL_WAREHOUSE_S3_ENDPOINT",
            "RDL_LAKEKEEPER_URL",
            "RDL_WAREHOUSE",
            "RDL_NAMESPACE",
        ] {
            command.env_remove(key);
        }
        command
            .output()
            .with_context(|| format!("run rdl {args:?}"))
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
