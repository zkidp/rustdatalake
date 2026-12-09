//! T28 end-to-end validation test: Stack J (MinIO + HMS 3.1.3 + Spark) with TPC-H
//! SF0.1, an `s3a://` table and a merge-on-read table as the source; the
//! rustdatalake R stack (`rdl up`) as the target.
//!
//! Run only on `rdl-dev`, inside `/tmp/rdl-docker.lock`, from a checkout at the
//! repository root (it writes `bench/stacks/j/.env` and uses `deploy/.env`). It
//! tears down both stacks on exit; the lock wrapper should also run
//! `docker compose -f bench/stacks/j/compose.yaml --profile seed down -v --remove-orphans`
//! and `rdl down --volumes --yes`.
//!
//! Faults are injected straight into RustFS with `aws-sdk-s3`, never through
//! `rdl migrate`.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::Arc,
    time::Instant,
};

use anyhow::{Context, Result, bail, ensure};
use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region},
    primitives::ByteStream,
};
use bytes::Bytes;
use iceberg::spec::{ManifestList, TableMetadata};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use rdl_common::{Config, VersionsLock};
use rdl_migrate::{
    location::ObjectUri,
    store::{S3Source, S3Target, SourceCredentials, SourceS3Settings, SourceStore, TargetReader},
    target::{Lakekeeper, TargetCatalog},
    validate::metadata::live_files,
};
use serde_json::Value;

const J_COMPOSE: &str = "bench/stacks/j/compose.yaml";
const HMS_URI: &str = "thrift://127.0.0.1:29083";
const MINIO: &str = "http://127.0.0.1:29000";
const J_LAKEKEEPER: &str = "http://127.0.0.1:28181";
const RUSTFS: &str = "http://127.0.0.1:9000";
const TPCH: [&str; 8] = [
    "region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem",
];
const MIG: [&str; 2] = ["s3a_events", "orders_mor"];
/// Fault A replaces a data file of this table; fault B deletes a manifest of the other.
const FAULT_A: &str = "nation";
const FAULT_B: &str = "region";

const MIG_SQL: &str = "\
CREATE NAMESPACE IF NOT EXISTS hms.mig LOCATION 's3://lake/hms-warehouse/mig.db';
CREATE TABLE hms.mig.s3a_events (id BIGINT, name STRING) USING iceberg LOCATION 's3a://lake/hms-warehouse/mig.db/s3a_events';
INSERT INTO hms.mig.s3a_events VALUES (1, 'a'), (2, 'b');
INSERT INTO hms.mig.s3a_events VALUES (3, 'c');
CREATE TABLE hms.mig.orders_mor (id BIGINT, status STRING) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read');
INSERT INTO hms.mig.orders_mor VALUES (1, 'new'), (2, 'new'), (3, 'new'), (4, 'new'), (5, 'new');
DELETE FROM hms.mig.orders_mor WHERE id = 2;
";

/// RustFS `lake` objects with ETags, Lakekeeper tables with metadata locations, and
/// the `lake` warehouse definition: everything `status` must leave untouched.
type TargetState = (
    Vec<(String, u64, Option<String>)>,
    Vec<(String, Option<String>)>,
    Value,
);

struct Harness {
    repo: PathBuf,
    work: tempfile::TempDir,
    minio_user: String,
    minio_password: String,
    runtime: tokio::runtime::Runtime,
    timings: Vec<(String, f64)>,
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = self.j(&["--profile", "seed", "down", "-v", "--remove-orphans"]);
        let _ = self.rdl(&["down", "--volumes", "--yes"], &[]);
    }
}

impl Harness {
    fn new() -> Result<Self> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let credentials = rdl_common::generate_credentials()?;
        Ok(Self {
            repo,
            work: tempfile::tempdir()?,
            minio_user: format!("mig{}", &credentials["RUSTFS_ACCESS_KEY"][..16]),
            minio_password: credentials["RUSTFS_SECRET_KEY"].clone(),
            runtime: tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?,
            timings: Vec::new(),
        })
    }

    fn plan_path(&self) -> PathBuf {
        self.work.path().join("plan.json")
    }

    fn plan_arg(&self) -> Result<String> {
        Ok(self.plan_path().to_str().context("plan path")?.to_owned())
    }

    fn j(&self, args: &[&str]) -> Result<Output> {
        Command::new("docker")
            .current_dir(&self.repo)
            .args(["compose", "-f", J_COMPOSE])
            .args(args)
            .output()
            .context("run docker compose for Stack J")
    }

    fn j_ok(&self, args: &[&str]) -> Result<Output> {
        let output = self.j(args)?;
        ensure!(
            output.status.success(),
            "docker compose {args:?} failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(output)
    }

    fn write_j_env(&self) -> Result<()> {
        let lock = VersionsLock::read(&self.repo)?;
        let credentials = rdl_common::generate_credentials()?;
        let mut env = String::new();
        for (key, image) in [
            ("MINIO_IMAGE", "minio"),
            ("POSTGRES_IMAGE", "postgres"),
            ("HIVE_METASTORE_IMAGE", "hive_metastore"),
            ("SPARK_IMAGE", "spark"),
            ("LAKEKEEPER_IMAGE", "lakekeeper"),
        ] {
            env.push_str(&format!("{key}={}\n", lock.image(image)?));
        }
        env.push_str(&format!("MINIO_ROOT_USER={}\n", self.minio_user));
        env.push_str(&format!("MINIO_ROOT_PASSWORD={}\n", self.minio_password));
        env.push_str("POSTGRES_USER=rdl\n");
        env.push_str(&format!(
            "POSTGRES_PASSWORD={}\n",
            credentials["POSTGRES_PASSWORD"]
        ));
        env.push_str(&format!(
            "LAKEKEEPER__PG_ENCRYPTION_KEY={}\n",
            credentials["LAKEKEEPER__PG_ENCRYPTION_KEY"]
        ));
        fs::write(self.repo.join("bench/stacks/j/.env"), env)?;
        Ok(())
    }

    /// `rdl` settings that point `rdl init` / `rdl seed` at Stack J's MinIO and its
    /// temporary Lakekeeper (bench/stacks/README.md 2.2).
    fn j_rdl_env(&self) -> Result<PathBuf> {
        let path = self.work.path().join("j-rdl.env");
        fs::write(
            &path,
            format!(
                "RDL_S3_ENDPOINT={MINIO}\nRDL_LAKEKEEPER_URL={J_LAKEKEEPER}\n\
                 RDL_WAREHOUSE_S3_ENDPOINT=http://minio:9000\nRDL_WAREHOUSE=lake\n\
                 RDL_NAMESPACE=demo\nRUSTFS_ACCESS_KEY={}\nRUSTFS_SECRET_KEY={}\n",
                self.minio_user, self.minio_password
            ),
        )?;
        Ok(path)
    }

    /// Run Spark SQL in Stack J; returns stdout (results only).
    fn spark(&self, sql: &str) -> Result<String> {
        let output = self.j(&[
            "exec",
            "-T",
            "spark",
            "/opt/spark/bin/spark-sql",
            "--properties-file",
            "/etc/rdl-spark/default.conf",
            "-S",
            "-e",
            sql,
        ])?;
        ensure!(
            output.status.success(),
            "spark-sql failed for {sql}:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(String::from_utf8(output.stdout)?)
    }

    fn spark_count(&self, qualified: &str) -> Result<i64> {
        let out = self.spark(&format!("SELECT count(*) FROM hms.{qualified}"))?;
        out.lines()
            .filter_map(|line| line.trim().parse::<i64>().ok())
            .next_back()
            .with_context(|| format!("no count in spark output: {out}"))
    }

    fn rdl(&self, args: &[&str], env: &[(&str, &str)]) -> Result<Output> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rdl"));
        command
            .current_dir(self.work.path())
            .arg("--project-dir")
            .arg(&self.repo)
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
            "RDL_MIGRATE_FAIL_AFTER_OBJECTS",
        ] {
            command.env_remove(key);
        }
        command
            .env("RDL_MIGRATE_SOURCE_ACCESS_KEY_ID", &self.minio_user)
            .env("RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY", &self.minio_password);
        for (key, value) in env {
            command.env(key, value);
        }
        command.output().context("execute rdl")
    }

    fn rdl_ok(&self, args: &[&str], env: &[(&str, &str)]) -> Result<Output> {
        let output = self.rdl(args, env)?;
        ensure!(
            output.status.success(),
            "rdl {args:?} failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(output)
    }

    /// Exit code and stdout; stderr is echoed for diagnosis.
    fn rdl_code(&self, args: &[&str]) -> Result<(i32, String)> {
        let output = self.rdl(args, &[])?;
        let code = output.status.code().unwrap_or(-1);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if !stderr.trim().is_empty() {
            eprintln!("rdl {args:?} exited {code}; stderr:\n{stderr}");
        }
        Ok((code, String::from_utf8(output.stdout)?))
    }

    fn plan(&self, allow_alternative: bool) -> Result<Value> {
        let plan = self.plan_arg()?;
        let mut args = vec![
            "migrate",
            "plan",
            "--hms-uri",
            HMS_URI,
            "--source-s3-endpoint",
            MINIO,
            "--include",
            "demo.*",
            "--include",
            "mig.*",
            "--out",
            &plan,
            "--json",
        ];
        if allow_alternative {
            args.push("--allow-alternative-schemes");
        }
        let (code, stdout) = self.rdl_code(&args)?;
        ensure!(code == 0, "rdl migrate plan exited {code}");
        serde_json::from_str(&stdout).context("plan --json output")
    }

    fn validate(&self, extra: &[&str]) -> Result<(i32, Value)> {
        let plan = self.plan_arg()?;
        let mut args = vec!["migrate", "validate", plan.as_str(), "--json"];
        args.extend(extra);
        let (code, stdout) = self.rdl_code(&args)?;
        let report: Value = serde_json::from_str(&stdout)
            .with_context(|| format!("validate --json output (exit {code}): {stdout}"))?;
        // The report file must match stdout.
        let written: Value = serde_json::from_slice(&fs::read(
            rdl_migrate::validate::validation_path(&self.plan_path()),
        )?)?;
        ensure!(written == report, "validation.json differs from stdout");
        Ok((code, report))
    }

    fn sql_count(&self, namespace: &str, table: &str) -> Result<i64> {
        let output = self.rdl_ok(
            &[
                "sql",
                "--format",
                "json",
                "-e",
                &format!("SELECT count(*) AS cnt FROM {namespace}.{table}"),
            ],
            &[("RDL_NAMESPACE", namespace)],
        )?;
        let rows: Value = serde_json::from_slice(&output.stdout)?;
        rows[0]["cnt"].as_i64().context("count row")
    }

    fn config(&self) -> Result<Config> {
        Ok(Config::from_project(&self.repo)?)
    }

    /// Raw `aws-sdk-s3` client on RustFS, for fault injection.
    fn rustfs_client(&self) -> Result<Client> {
        let config = self.config()?;
        let (access, secret) = config.s3_credentials();
        Ok(Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .endpoint_url(RUSTFS)
                .region(Region::new("us-east-1"))
                .force_path_style(true)
                .credentials_provider(Credentials::new(access, secret, None, None, "it"))
                .build(),
        ))
    }

    fn rustfs_reader(&self) -> Result<S3Source> {
        let config = self.config()?;
        let (access, secret) = config.s3_credentials();
        Ok(S3Source::new(
            &SourceS3Settings::new(RUSTFS, "us-east-1", false)?,
            &SourceCredentials::new(access, secret, None),
        ))
    }

    fn lake_warehouse(&self) -> Result<Value> {
        let config = self.config()?;
        let catalog = Lakekeeper::new(self.config()?);
        let id = self
            .runtime
            .block_on(catalog.warehouse("lake"))?
            .context("lake warehouse")?
            .id;
        let url = format!("{}management/v1/warehouse/{id}", config.lakekeeper_url);
        Ok(reqwest::blocking::Client::builder()
            .no_proxy()
            .build()?
            .get(url)
            .send()?
            .error_for_status()?
            .json()?)
    }

    /// Current `loadTable` metadata of a migrated table.
    fn target_metadata(&self, namespace: &str, table: &str) -> Result<TableMetadata> {
        let catalog = Lakekeeper::new(self.config()?);
        self.runtime.block_on(async {
            let warehouse = catalog.warehouse("lake").await?.context("lake warehouse")?;
            let loaded = catalog
                .load_table_metadata(&warehouse.id, namespace, table)
                .await?
                .with_context(|| format!("{namespace}.{table} not registered"))?;
            Ok(serde_json::from_value(loaded.metadata)?)
        })
    }

    fn target_state(&self) -> Result<TargetState> {
        let reader = self.rustfs_reader()?;
        let target = S3Target::new(&self.config()?);
        let catalog = Lakekeeper::new(self.config()?);
        let (objects, tables) = self.runtime.block_on(async {
            let mut objects = Vec::new();
            let listed = reader
                .list("lake", "")
                .await
                .map_err(|error| anyhow::anyhow!("list RustFS: {error}"))?;
            for (key, size) in listed {
                let etag = rdl_migrate::store::TargetStore::head(&target, "lake", &key)
                    .await
                    .map_err(|error| anyhow::anyhow!("head {key}: {error}"))?
                    .and_then(|meta| meta.etag);
                objects.push((key, size, etag));
            }
            objects.sort();
            let warehouse = catalog.warehouse("lake").await?.context("lake warehouse")?;
            let mut tables = Vec::new();
            for listed in catalog.list_tables(&warehouse.id).await? {
                let location = catalog
                    .load_table(&warehouse.id, &listed.namespace, &listed.name)
                    .await?
                    .and_then(|table| table.metadata_location);
                tables.push((format!("{}.{}", listed.namespace, listed.name), location));
            }
            tables.sort();
            Ok::<_, anyhow::Error>((objects, tables))
        })?;
        Ok((objects, tables, self.lake_warehouse()?))
    }

    fn step<T>(&mut self, name: &str, body: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        println!("=== {name}");
        let started = Instant::now();
        let result = body(self);
        let secs = started.elapsed().as_secs_f64();
        println!("    {name}: {secs:.1}s");
        self.timings.push((name.to_owned(), secs));
        result.with_context(|| format!("step {name}"))
    }
}

fn plan_table<'a>(plan: &'a Value, database: &str, name: &str) -> Result<&'a Value> {
    plan["tables"]
        .as_array()
        .context("tables")?
        .iter()
        .find(|table| table["database"] == database && table["table"] == name)
        .with_context(|| format!("{database}.{name} not in plan"))
}

fn report_table<'a>(report: &'a Value, database: &str, name: &str) -> Result<&'a Value> {
    report["tables"]
        .as_array()
        .context("tables")?
        .iter()
        .find(|table| table["database"] == database && table["table"] == name)
        .with_context(|| format!("{database}.{name} not in report"))
}

fn level_status<'a>(table: &'a Value, level: &str) -> &'a str {
    table["levels"]
        .as_array()
        .and_then(|levels| levels.iter().find(|entry| entry["level"] == level))
        .and_then(|entry| entry["status"].as_str())
        .unwrap_or("missing")
}

/// Every migrated table (database, table).
fn migrated() -> Vec<(&'static str, &'static str)> {
    TPCH.iter()
        .map(|table| ("demo", *table))
        .chain(MIG.iter().map(|table| ("mig", *table)))
        .collect()
}

/// A valid Parquet file with the same schema (field ids included) as `original`
/// but fewer rows.
fn fewer_rows_parquet(original: Bytes) -> Result<(Bytes, usize, usize)> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(original)?.build()?;
    let batches: Vec<_> = reader.collect::<std::result::Result<_, _>>()?;
    let schema = batches.first().context("empty data file")?.schema();
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    ensure!(rows > 1, "data file has {rows} rows");
    let keep = rows / 2;
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), None)?;
    let mut left = keep;
    for batch in &batches {
        if left == 0 {
            break;
        }
        let take = left.min(batch.num_rows());
        writer.write(&batch.slice(0, take))?;
        left -= take;
    }
    writer.close()?;
    Ok((Bytes::from(out), rows, keep))
}

#[test]
#[ignore = "requires Docker, Stack J images and the R stack; run on rdl-dev inside /tmp/rdl-docker.lock"]
fn it_migrate_validate() -> Result<()> {
    let total = Instant::now();
    let mut h = Harness::new()?;
    let queries: Vec<String> = (1..=22)
        .map(|n| {
            h.repo
                .join(format!("bench/queries/tpch/q{n:02}.sql"))
                .display()
                .to_string()
        })
        .collect();

    // --- Source: Stack J with TPC-H SF0.1 (README 2.2) and two Spark tables ---
    h.step("source: start Stack J and the temporary Lakekeeper", |h| {
        let _ = h.j(&["--profile", "seed", "down", "-v", "--remove-orphans"]);
        h.write_j_env()?;
        h.j_ok(&["up", "-d", "--wait", "--wait-timeout", "300"])?;
        h.j_ok(&[
            "--profile",
            "seed",
            "up",
            "-d",
            "--wait",
            "--wait-timeout",
            "180",
            "lakekeeper",
        ])?;
        Ok(())
    })?;
    let j_env = h.j_rdl_env()?;
    let j_env = j_env.to_str().context("env path")?.to_owned();
    h.step("source: rdl init + rdl seed tpch-sf0.1 into Stack J", |h| {
        h.rdl_ok(&["init", "--timeout", "180"], &[("RDL_ENV_FILE", &j_env)])?;
        h.rdl_ok(&["seed", "tpch-sf0.1"], &[("RDL_ENV_FILE", &j_env)])?;
        Ok(())
    })?;
    h.step("source: register TPC-H in HMS, drop the temporary Lakekeeper", |h| {
        let http = reqwest::blocking::Client::builder().no_proxy().build()?;
        let warehouses: Value = http
            .get(format!("{J_LAKEKEEPER}/management/v1/warehouse"))
            .send()?
            .error_for_status()?
            .json()?;
        let id = warehouses["warehouses"]
            .as_array()
            .and_then(|list| list.iter().find(|entry| entry["name"] == "lake"))
            .and_then(|entry| entry["warehouse-id"].as_str())
            .context("temporary lake warehouse")?
            .to_owned();
        let mut sql = String::from("CREATE NAMESPACE IF NOT EXISTS hms.demo;\n");
        for table in TPCH {
            let loaded: Value = http
                .get(format!(
                    "{J_LAKEKEEPER}/catalog/v1/{id}/namespaces/demo/tables/{table}"
                ))
                .send()?
                .error_for_status()?
                .json()?;
            let location = loaded["metadata-location"]
                .as_str()
                .context("metadata-location")?;
            sql.push_str(&format!(
                "CALL hms.system.register_table(table => 'hms.demo.{table}', metadata_file => '{}');\n",
                location.replace('\'', "''")
            ));
        }
        h.j_ok(&["--profile", "seed", "stop", "lakekeeper"])?;
        h.j_ok(&["--profile", "seed", "rm", "-f", "lakekeeper", "lakekeeper-migrate"])?;
        h.spark(&sql)?;
        Ok(())
    })?;
    h.step("source: Spark s3a and merge-on-read tables", |h| {
        h.spark(MIG_SQL)?;
        Ok(())
    })?;
    let mut spark_counts = BTreeMap::new();
    h.step("source: Spark counts", |h| {
        for (database, table) in migrated() {
            spark_counts.insert(
                format!("{database}.{table}"),
                h.spark_count(&format!("{database}.{table}"))?,
            );
        }
        println!("    spark counts {spark_counts:?}");
        ensure!(spark_counts["mig.s3a_events"] == 3, "s3a_events rows");
        ensure!(spark_counts["mig.orders_mor"] == 4, "orders_mor rows");
        ensure!(spark_counts["demo.lineitem"] > 500_000, "lineitem rows");
        Ok(())
    })?;
    h.step("target: rdl up", |h| {
        h.rdl_ok(&["up", "--timeout", "180"], &[])?;
        Ok(())
    })?;

    // 1. Without the option the s3a table is blocked.
    h.step("1 plan without --allow-alternative-schemes", |h| {
        let plan = h.plan(false)?;
        let table = plan_table(&plan, "mig", "s3a_events")?;
        ensure!(
            table["status"] == "blocked" && table["reason"] == "alt-scheme",
            "s3a_events: {table}"
        );
        Ok(())
    })?;

    // 2. With the option: plan, run, query.
    h.step("2 plan + run with --allow-alternative-schemes", |h| {
        let plan = h.plan(true)?;
        for (database, table) in migrated() {
            let entry = plan_table(&plan, database, table)?;
            ensure!(entry["status"] == "ready", "{database}.{table}: {entry}");
        }
        ensure!(
            plan["warehouse_settings"][0]["warehouse"] == "lake",
            "plan lacks the warehouse setting: {}",
            plan["warehouse_settings"]
        );
        let plan_arg = h.plan_arg()?;
        let (code, stdout) = h.rdl_code(&[
            "migrate",
            "run",
            &plan_arg,
            "--allow-alternative-schemes",
            "--json",
        ])?;
        ensure!(code == 0, "run exit code {code}: {stdout}");
        let report: Value = serde_json::from_str(&stdout)?;
        ensure!(
            report["warehouse_settings"] == serde_json::json!(["lake"]),
            "run did not set the warehouse option: {}",
            report["warehouse_settings"]
        );
        for (database, table) in migrated() {
            let entry = report_table(&report, database, table)?;
            ensure!(entry["status"] == "migrated", "{database}.{table}: {entry}");
        }
        let warehouse = h.lake_warehouse()?;
        ensure!(
            warehouse["storage-profile"]["allow-alternative-protocols"] == true,
            "lake warehouse: {}",
            warehouse["storage-profile"]
        );
        let count = h.sql_count("mig", "s3a_events")?;
        ensure!(
            count == spark_counts["mig.s3a_events"],
            "s3a_events: rdl sql {count} vs spark {}",
            spark_counts["mig.s3a_events"]
        );
        println!("    s3a_events: rdl sql {count} = spark");
        Ok(())
    })?;

    // 3. rdl init still accepts the warehouse.
    h.step("3 rdl init after the warehouse change", |h| {
        let output = h.rdl(&["init", "--timeout", "120"], &[])?;
        let all = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        println!("{all}");
        ensure!(output.status.success(), "rdl init failed: {all}");
        ensure!(
            !all.contains("不一致") && !all.to_ascii_lowercase().contains("mismatch"),
            "rdl init reported a warehouse mismatch: {all}"
        );
        Ok(())
    })?;

    // 4. Full validation with the 22 TPC-H queries.
    h.step("4 validate (sample, 22 TPC-H queries)", |h| {
        let mut args = Vec::new();
        for query in &queries {
            args.push("--queries");
            args.push(query.as_str());
        }
        let (code, report) = h.validate(&args)?;
        println!(
            "    level timings (ms): {}, total {} ms",
            report["level_elapsed_ms"], report["elapsed_ms"]
        );
        for (database, table) in migrated() {
            let entry = report_table(&report, database, table)?;
            for level in ["metadata", "count", "sample"] {
                ensure!(
                    level_status(entry, level) == "pass",
                    "{database}.{table} {level}: {entry}"
                );
            }
        }
        let results = report["queries"].as_array().context("queries")?;
        ensure!(results.len() == 22, "{} query results", results.len());
        for query in results {
            ensure!(query["status"] == "pass", "query: {query}");
        }
        ensure!(
            code == 0 && report["passed"] == true,
            "validate exit {code}"
        );
        Ok(())
    })?;

    // 5. Spark cross-check of every migrated table.
    h.step("5 Spark count = rdl sql count", |h| {
        for (database, table) in migrated() {
            let count = h.sql_count(database, table)?;
            let spark = spark_counts[&format!("{database}.{table}")];
            println!("    {database}.{table}: rdl sql {count}, spark {spark}");
            ensure!(count == spark, "{database}.{table}: {count} != {spark}");
        }
        Ok(())
    })?;

    // 6. Fault A: a data file replaced by a valid Parquet with fewer rows.
    h.step("6 fault A: replace a data file", |h| {
        let metadata = h.target_metadata("demo", FAULT_A)?;
        let target = S3Target::new(&h.config()?);
        let client = h.rustfs_client()?;
        h.runtime.block_on(async {
            let files = live_files(&TargetReader(&target), &metadata)
                .await
                .map_err(|error| anyhow::anyhow!(error))?;
            let file = files
                .iter()
                .find(|file| file.content == "data")
                .context("no data file")?;
            let uri = ObjectUri::parse(&file.path).context("data file path")?;
            let original = rdl_migrate::store::TargetStore::get(&target, &uri.authority, &uri.key)
                .await
                .map_err(|error| anyhow::anyhow!("get {}: {error}", file.path))?;
            let (replacement, before, after) = fewer_rows_parquet(original)?;
            client
                .delete_object()
                .bucket(&uri.authority)
                .key(&uri.key)
                .send()
                .await?;
            client
                .put_object()
                .bucket(&uri.authority)
                .key(&uri.key)
                .body(ByteStream::from(replacement))
                .send()
                .await?;
            println!("    replaced {} ({before} rows -> {after} rows)", file.path);
            Ok::<_, anyhow::Error>(())
        })?;
        let (code, report) = h.validate(&[])?;
        ensure!(code == 1, "validate exit code {code} after fault A");
        let entry = report_table(&report, "demo", FAULT_A)?;
        let (count, sample) = (level_status(entry, "count"), level_status(entry, "sample"));
        println!("    demo.{FAULT_A}: count {count}, sample {sample}");
        ensure!(
            count != "pass" || sample != "pass",
            "fault A not detected: {entry}"
        );
        Ok(())
    })?;

    // 7. Fault B: a manifest deleted.
    h.step("7 fault B: delete a manifest", |h| {
        let metadata = h.target_metadata("demo", FAULT_B)?;
        let target = S3Target::new(&h.config()?);
        let client = h.rustfs_client()?;
        h.runtime.block_on(async {
            let list_path = metadata
                .current_snapshot()
                .context("no current snapshot")?
                .manifest_list()
                .to_owned();
            let uri = ObjectUri::parse(&list_path).context("manifest list path")?;
            let bytes = rdl_migrate::store::TargetStore::get(&target, &uri.authority, &uri.key)
                .await
                .map_err(|error| anyhow::anyhow!("get {list_path}: {error}"))?;
            let list = ManifestList::parse_with_version(&bytes, metadata.format_version())?;
            let manifest = &list.entries().first().context("no manifest")?.manifest_path;
            let uri = ObjectUri::parse(manifest).context("manifest path")?;
            client
                .delete_object()
                .bucket(&uri.authority)
                .key(&uri.key)
                .send()
                .await?;
            println!("    deleted {manifest}");
            Ok::<_, anyhow::Error>(())
        })?;
        let (code, report) = h.validate(&[])?;
        ensure!(code == 1, "validate exit code {code} after fault B");
        let entry = report_table(&report, "demo", FAULT_B)?;
        let metadata_level = level_status(entry, "metadata");
        println!("    demo.{FAULT_B}: metadata {metadata_level}: {entry}");
        ensure!(metadata_level == "error", "fault B: {entry}");
        let text = entry.to_string();
        ensure!(
            text.contains("cannot read manifest"),
            "fault B not reported as a read failure: {entry}"
        );
        // Fault A is still reported; the other tables still pass.
        let fault_a = report_table(&report, "demo", FAULT_A)?;
        ensure!(
            level_status(fault_a, "count") != "pass" || level_status(fault_a, "sample") != "pass",
            "fault A no longer reported"
        );
        for (database, table) in migrated() {
            if database == "demo" && (table == FAULT_A || table == FAULT_B) {
                continue;
            }
            let entry = report_table(&report, database, table)?;
            for level in ["metadata", "count", "sample"] {
                ensure!(
                    level_status(entry, level) == "pass",
                    "{database}.{table} {level}: {entry}"
                );
            }
        }
        Ok(())
    })?;

    // 8. status is read-only and reflects all of the above.
    h.step("8 status --json", |h| {
        let before = h.target_state()?;
        let plan_arg = h.plan_arg()?;
        let (code, stdout) = h.rdl_code(&["migrate", "status", &plan_arg, "--json"])?;
        ensure!(code == 0, "status exit code {code}");
        let status: Value = serde_json::from_str(&stdout).context("status --json is JSON")?;
        let after = h.target_state()?;
        ensure!(before == after, "status changed RustFS or Lakekeeper");
        for (database, table) in migrated() {
            let entry = report_table(&status, database, table)?;
            ensure!(
                entry["plan_status"] == "ready",
                "{database}.{table}: {entry}"
            );
            ensure!(
                entry["journal"]["last_status"] == "migrated"
                    && entry["journal"]["last_register"] == "ok",
                "{database}.{table} journal: {entry}"
            );
            ensure!(
                entry["target"]["registered"] == true
                    && entry["target"]["matches_plan"] == true
                    && entry["target"]["uuid_matches"] == true,
                "{database}.{table} target: {entry}"
            );
            ensure!(
                entry["source"]["advanced"] == false,
                "{database}.{table} source: {entry}"
            );
            let faulty = database == "demo" && (table == FAULT_A || table == FAULT_B);
            ensure!(
                entry["validation"]["passed"] == !faulty,
                "{database}.{table} validation: {entry}"
            );
        }
        let uploads = status["incomplete_multipart_uploads"]
            .as_array()
            .context("incomplete_multipart_uploads")?;
        println!("    unfinished multipart uploads: {}", uploads.len());
        Ok(())
    })?;

    println!("\n=== summary");
    for (name, secs) in &h.timings {
        println!("  {secs:>7.1}s  {name}");
    }
    println!("  total {:.1}s", total.elapsed().as_secs_f64());
    if h.timings.is_empty() {
        bail!("no steps ran");
    }
    Ok(())
}
