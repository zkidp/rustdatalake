//! T27 end-to-end migration test: Stack J (MinIO + HMS 3.1.3 + Spark) as the source,
//! the rustdatalake R stack (`rdl up`) as the target.
//!
//! Run only on `rdl-dev`, inside `/tmp/rdl-docker.lock`, from the repository root
//! (it uses `bench/stacks/j/.env` and `deploy/.env` there). It tears down both stacks
//! on exit; the lock wrapper should also run the card's cleanup commands.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Instant,
};

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use rdl_common::{Config, VersionsLock};
use rdl_migrate::{
    store::{S3Source, S3Target, SourceCredentials, SourceS3Settings, SourceStore, TargetStore},
    target::{Lakekeeper, TargetCatalog},
};
use serde_json::Value;

const J_COMPOSE: &str = "bench/stacks/j/compose.yaml";
const HMS_URI: &str = "thrift://127.0.0.1:29083";
const MINIO: &str = "http://127.0.0.1:29000";
const RUSTFS: &str = "http://127.0.0.1:9000";
const MIGRATED: [&str; 3] = ["events", "orders_p", "orders_mor"];
const CONFLICT_BODY: &[u8] = b"rdl-conflict-test";

/// RustFS `lake` objects, the conflict object ETag, and Lakekeeper tables.
type TargetSnapshot = (Vec<(String, u64)>, String, Vec<String>);

struct Harness {
    repo: PathBuf,
    work: tempfile::TempDir,
    minio_user: String,
    minio_password: String,
    runtime: tokio::runtime::Runtime,
    timings: Vec<(String, f64)>,
    copied_objects: u64,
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
            copied_objects: 0,
        })
    }

    fn plan_path(&self) -> PathBuf {
        self.work.path().join("plan.json")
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

    fn spark_count(&self, table: &str) -> Result<i64> {
        let out = self.spark(&format!("SELECT count(*) FROM hms.mig.{table}"))?;
        out.lines()
            .filter_map(|line| line.trim().parse::<i64>().ok())
            .next_back()
            .with_context(|| format!("no count in spark output: {out}"))
    }

    fn spark_snapshots(&self, table: &str) -> Result<BTreeSet<i64>> {
        let out = self.spark(&format!(
            "SELECT snapshot_id FROM hms.mig.{table}.snapshots"
        ))?;
        Ok(out
            .lines()
            .filter_map(|line| line.trim().parse::<i64>().ok())
            .collect())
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

    fn rdl_code(&self, args: &[&str], env: &[(&str, &str)]) -> Result<(i32, String)> {
        let output = self.rdl(args, env)?;
        let code = output.status.code().unwrap_or(-1);
        let stdout = String::from_utf8(output.stdout)?;
        if code == 1 || code == -1 {
            eprintln!(
                "rdl {args:?} exited {code}\nstderr: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        Ok((code, stdout))
    }

    fn plan(&self) -> Result<Value> {
        let plan = self.plan_path();
        let plan = plan.to_str().context("plan path")?;
        let (code, stdout) = self.rdl_code(
            &[
                "migrate",
                "plan",
                "--hms-uri",
                HMS_URI,
                "--source-s3-endpoint",
                MINIO,
                "--include",
                "mig.*",
                "--out",
                plan,
                "--json",
            ],
            &[],
        )?;
        ensure!(code == 0, "rdl migrate plan exited {code}");
        let json: Value = serde_json::from_str(&stdout).context("plan --json output")?;
        Ok(json)
    }

    fn run(&self, extra: &[&str], env: &[(&str, &str)]) -> Result<(i32, Option<Value>)> {
        let plan = self.plan_path();
        let mut args = vec![
            "migrate",
            "run",
            plan.to_str().context("plan path")?,
            "--json",
        ];
        args.extend(extra);
        let (code, stdout) = self.rdl_code(&args, env)?;
        let report = serde_json::from_str(&stdout).ok();
        Ok((code, report))
    }

    fn sql_count(&self, table: &str) -> Result<i64> {
        let output = self.rdl(
            &[
                "sql",
                "--format",
                "json",
                "-e",
                &format!("SELECT count(*) AS cnt FROM mig.{table}"),
            ],
            &[("RDL_NAMESPACE", "mig")],
        )?;
        ensure!(
            output.status.success(),
            "rdl sql count {table} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let rows: Value = serde_json::from_slice(&output.stdout)?;
        rows[0]["cnt"].as_i64().context("count row")
    }

    fn config(&self) -> Result<Config> {
        Ok(Config::from_project(&self.repo)?)
    }

    fn minio(&self) -> S3Source {
        S3Source::new(
            &SourceS3Settings::new(MINIO, "us-east-1", false).expect("constant endpoint"),
            &SourceCredentials::new(&self.minio_user, &self.minio_password, None),
        )
    }

    fn rustfs_reader(&self) -> Result<S3Source> {
        let config = self.config()?;
        let (access, secret) = config.s3_credentials();
        Ok(S3Source::new(
            &SourceS3Settings::new(RUSTFS, "us-east-1", false)?,
            &SourceCredentials::new(access, secret, None),
        ))
    }

    /// RustFS `lake` objects plus the conflict object's ETag, and Lakekeeper tables.
    fn target_state(&self, conflict_key: &str) -> Result<TargetSnapshot> {
        let reader = self.rustfs_reader()?;
        let target = S3Target::new(&self.config()?);
        let catalog = Lakekeeper::new(self.config()?);
        self.runtime.block_on(async {
            let mut objects = reader
                .list("lake", "")
                .await
                .map_err(|error| anyhow::anyhow!("list RustFS: {error}"))?;
            objects.sort();
            let etag = target
                .head("lake", conflict_key)
                .await
                .map_err(|error| anyhow::anyhow!("head conflict object: {error}"))?
                .and_then(|meta| meta.etag)
                .context("conflict object missing")?;
            let warehouse = catalog.warehouse("lake").await?.context("lake warehouse")?;
            let mut tables: Vec<String> = catalog
                .list_tables(&warehouse.id)
                .await?
                .into_iter()
                .map(|table| format!("{}.{}", table.namespace, table.name))
                .collect();
            tables.sort();
            Ok((objects, etag, tables))
        })
    }

    fn mig_tables(&self) -> Result<Vec<String>> {
        let catalog = Lakekeeper::new(self.config()?);
        self.runtime.block_on(async {
            let warehouse = catalog.warehouse("lake").await?.context("lake warehouse")?;
            Ok(catalog
                .list_tables(&warehouse.id)
                .await?
                .into_iter()
                .filter(|table| table.namespace == "mig")
                .map(|table| table.name)
                .collect())
        })
    }

    fn load_table(&self, table: &str) -> Result<Value> {
        let config = self.config()?;
        let catalog = Lakekeeper::new(self.config()?);
        let id = self
            .runtime
            .block_on(catalog.warehouse("lake"))?
            .context("lake warehouse")?
            .id;
        let url = format!(
            "{}catalog/v1/{id}/namespaces/mig/tables/{table}",
            config.lakekeeper_url
        );
        let response = reqwest::blocking::Client::builder()
            .no_proxy()
            .build()?
            .get(url)
            .send()?
            .error_for_status()?;
        Ok(response.json()?)
    }

    fn source_metadata(&self, location: &str) -> Result<Value> {
        let uri = rdl_migrate::location::ObjectUri::parse(location).context("location")?;
        let bytes = self
            .runtime
            .block_on(self.minio().get(&uri.authority, &uri.key))
            .map_err(|error| anyhow::anyhow!("read source metadata: {error}"))?;
        Ok(serde_json::from_slice(&bytes)?)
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

fn table<'a>(plan: &'a Value, name: &str) -> Result<&'a Value> {
    plan["tables"]
        .as_array()
        .context("tables")?
        .iter()
        .find(|table| table["database"] == "mig" && table["table"] == name)
        .with_context(|| format!("mig.{name} not in plan"))
}

fn report_table<'a>(report: &'a Value, name: &str) -> Result<&'a Value> {
    report["tables"]
        .as_array()
        .context("tables")?
        .iter()
        .find(|table| table["database"] == "mig" && table["table"] == name)
        .with_context(|| format!("mig.{name} not in report"))
}

fn snapshot_ids(metadata: &Value) -> BTreeSet<i64> {
    metadata["snapshots"]
        .as_array()
        .map(|snapshots| {
            snapshots
                .iter()
                .filter_map(|snapshot| snapshot["snapshot-id"].as_i64())
                .collect()
        })
        .unwrap_or_default()
}

fn create_legacy_hive_table() -> Result<()> {
    use hive_metastore::model::{FieldSchema, SerDeInfo, StorageDescriptor, Table};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let client = hive_metastore::Client::builder().uri(HMS_URI).build()?;
        let table = Table::builder("mig", "legacy_hive")
            .table_type("EXTERNAL_TABLE")
            .parameter("EXTERNAL", "TRUE")
            .sd(StorageDescriptor::builder()
                .columns([
                    FieldSchema::new("id", "bigint"),
                    FieldSchema::new("name", "string"),
                ])
                .location("s3a://lake/legacy/legacy_hive")
                .input_format("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat")
                .output_format("org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat")
                .serde_info(SerDeInfo::with_serialization_lib(
                    "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                ))
                .build())
            .build();
        client.create_table(&table).await?;
        Ok::<_, hive_metastore::Error>(())
    })?;
    Ok(())
}

const SETUP_SQL: &str = "\
CREATE NAMESPACE IF NOT EXISTS hms.mig LOCATION 's3://lake/hms-warehouse/mig.db';
CREATE TABLE hms.mig.events (id BIGINT, name STRING) USING iceberg;
INSERT INTO hms.mig.events VALUES (1, 'a'), (2, 'b');
INSERT INTO hms.mig.events VALUES (3, 'c');
INSERT INTO hms.mig.events VALUES (4, 'd'), (5, 'e');
CREATE TABLE hms.mig.orders_p (id BIGINT, ts TIMESTAMP, amount DOUBLE) USING iceberg PARTITIONED BY (days(ts));
INSERT INTO hms.mig.orders_p VALUES (1, TIMESTAMP '2026-01-01 10:00:00', 1.5), (2, TIMESTAMP '2026-01-02 11:00:00', 2.5);
ALTER TABLE hms.mig.orders_p ADD COLUMN note STRING;
INSERT INTO hms.mig.orders_p VALUES (3, TIMESTAMP '2026-01-02 12:00:00', 3.5, 'x'), (4, TIMESTAMP '2026-01-03 09:00:00', 4.5, 'y');
ALTER TABLE hms.mig.orders_p CREATE TAG t1;
CREATE TABLE hms.mig.orders_mor (id BIGINT, status STRING) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read');
INSERT INTO hms.mig.orders_mor VALUES (1, 'new'), (2, 'new'), (3, 'new'), (4, 'new'), (5, 'new');
DELETE FROM hms.mig.orders_mor WHERE id = 2;
UPDATE hms.mig.orders_mor SET status = 'done' WHERE id = 3;
CREATE TABLE hms.mig.bad_props (id BIGINT) USING iceberg TBLPROPERTIES ('write.data.path'='s3://lake/hms-warehouse/mig.db/bad_props/data');
INSERT INTO hms.mig.bad_props VALUES (1);
CREATE TABLE hms.mig.conflict (id BIGINT) USING iceberg;
INSERT INTO hms.mig.conflict VALUES (1), (2);
";

#[test]
#[ignore = "requires Docker, Stack J images and the R stack; run on rdl-dev inside /tmp/rdl-docker.lock"]
fn it_migrate() -> Result<()> {
    let total = Instant::now();
    let mut h = Harness::new()?;

    // --- Source: Stack J ---
    h.step("source: start Stack J", |h| {
        let _ = h.j(&["--profile", "seed", "down", "-v", "--remove-orphans"]);
        h.write_j_env()?;
        h.j_ok(&["up", "-d", "--wait", "--wait-timeout", "300"])?;
        Ok(())
    })?;
    h.step("source: create tables with Spark", |h| {
        h.spark(SETUP_SQL)?;
        create_legacy_hive_table()
    })?;
    let mut spark_counts = BTreeMap::new();
    let mut spark_snapshots = BTreeMap::new();
    h.step("source: record counts and snapshots", |h| {
        for name in MIGRATED {
            spark_counts.insert(name, h.spark_count(name)?);
            spark_snapshots.insert(name, h.spark_snapshots(name)?);
        }
        println!("    spark counts {spark_counts:?}");
        ensure!(
            spark_counts["orders_mor"] == 4,
            "orders_mor must have 4 rows after DELETE"
        );
        ensure!(
            spark_snapshots["events"].len() == 3,
            "events must have 3 snapshots"
        );
        Ok(())
    })?;

    // --- Target: R stack, plus the conflicting object ---
    let conflict_key = h.step("target: rdl up and plant the conflict object", |h| {
        let output = h.rdl(&["up", "--timeout", "180"], &[])?;
        ensure!(
            output.status.success(),
            "rdl up failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let minio = h.minio();
        let target = S3Target::new(&h.config()?);
        h.runtime.block_on(async {
            let keys = minio
                .list("lake", "hms-warehouse/mig.db/conflict/data/")
                .await
                .map_err(|error| anyhow::anyhow!("list source: {error}"))?;
            let (key, size) = keys
                .into_iter()
                .find(|(key, _)| key.ends_with(".parquet"))
                .context("no data file for mig.conflict")?;
            ensure!(size != CONFLICT_BODY.len() as u64, "sizes must differ");
            target
                .put_if_absent("lake", &key, Bytes::from_static(CONFLICT_BODY))
                .await
                .map_err(|error| anyhow::anyhow!("put conflict object: {error}"))?;
            println!("    conflict key {key} (source {size} bytes, target 17 bytes)");
            Ok(key)
        })
    })?;
    let conflict_etag = h.target_state(&conflict_key)?.1;

    // 1 + 2. plan, read-only.
    let before = h.target_state(&conflict_key)?;
    let plan = h.step("1 plan", |h| {
        let plan = h.plan()?;
        for name in MIGRATED {
            ensure!(
                table(&plan, name)?["status"] == "ready",
                "{name} not ready: {}",
                table(&plan, name)?
            );
        }
        let bad = table(&plan, "bad_props")?;
        ensure!(
            bad["status"] == "blocked" && bad["reason"] == "unsupported-property:write.data.path",
            "bad_props: {bad}"
        );
        let conflict = table(&plan, "conflict")?;
        ensure!(
            conflict["status"] == "blocked" && conflict["reason"] == "target-object-conflict",
            "conflict: {conflict}"
        );
        let listed = &conflict["conflicts"][0];
        ensure!(
            listed["path"] == format!("s3://lake/{conflict_key}")
                && listed["target_size"] == 17
                && listed["source_size"].as_u64() != Some(17),
            "conflict listing: {listed}"
        );
        ensure!(
            table(&plan, "legacy_hive")?["status"] == "skipped-non-iceberg",
            "legacy_hive not skipped"
        );
        let text = fs::read_to_string(h.plan_path())?;
        ensure!(
            !text.contains(&h.minio_password) && !text.contains(&h.minio_user),
            "plan file contains source credentials"
        );
        Ok(plan)
    })?;
    h.step("2 plan is read-only", |h| {
        ensure!(
            h.target_state(&conflict_key)? == before,
            "plan changed the target"
        );
        Ok(())
    })?;
    let ready_objects: u64 = MIGRATED
        .iter()
        .map(|name| table(&plan, name).map(|t| t["object_count"].as_u64().unwrap_or(0)))
        .sum::<Result<u64>>()?;
    println!("    ready tables hold {ready_objects} objects");

    // 3. dry-run.
    h.step("3 run --dry-run", |h| {
        let (code, report) = h.run(&["--dry-run"], &[])?;
        let report = report.context("dry-run report")?;
        ensure!(code == 2, "dry-run exit code {code}");
        ensure!(
            report["objects_to_copy"].as_u64() == Some(ready_objects),
            "dry-run objects_to_copy {} != {ready_objects}",
            report["objects_to_copy"]
        );
        ensure!(
            h.target_state(&conflict_key)? == before,
            "dry-run changed the target"
        );
        Ok(())
    })?;

    // 4. interrupted run.
    h.step("4 run interrupted after 5 objects", |h| {
        let (code, _) = h.run(
            &["--concurrency", "1"],
            &[("RDL_MIGRATE_FAIL_AFTER_OBJECTS", "5")],
        )?;
        ensure!(code == 1, "interrupted run exit code {code}");
        ensure!(
            h.mig_tables()?.is_empty(),
            "tables registered after interruption"
        );
        Ok(())
    })?;

    // 5. resumed run.
    h.step("5 run resumes", |h| {
        let (code, report) = h.run(&[], &[])?;
        let report = report.context("run report")?;
        ensure!(code == 2, "run exit code {code}");
        let copied = report["objects_copied"]
            .as_u64()
            .context("objects_copied")?;
        ensure!(
            copied == ready_objects - 5,
            "copied {copied}, expected {ready_objects} - 5"
        );
        h.copied_objects += copied + 5;
        for name in MIGRATED {
            ensure!(
                report_table(&report, name)?["status"] == "migrated",
                "{name}"
            );
        }
        Ok(())
    })?;

    // 6. catalog view equals the source.
    h.step("6 loadTable matches the source", |h| {
        for name in MIGRATED {
            let location = table(&plan, name)?["source_metadata_location"]
                .as_str()
                .context("location")?;
            let source = h.source_metadata(location)?;
            let loaded = h.load_table(name)?;
            let target = &loaded["metadata"];
            ensure!(loaded["metadata-location"] == location, "{name} location");
            ensure!(target["table-uuid"] == source["table-uuid"], "{name} uuid");
            ensure!(
                target["current-snapshot-id"] == source["current-snapshot-id"],
                "{name} current snapshot"
            );
            ensure!(
                snapshot_ids(target) == snapshot_ids(&source),
                "{name} snapshots"
            );
            ensure!(
                snapshot_ids(target) == spark_snapshots[name],
                "{name} vs spark"
            );
        }
        let orders_p = h.load_table("orders_p")?;
        ensure!(
            orders_p["metadata"]["refs"]["t1"]["type"] == "tag",
            "tag t1 missing: {}",
            orders_p["metadata"]["refs"]
        );
        Ok(())
    })?;

    // 7. row counts.
    h.step("7 rdl sql counts", |h| {
        for name in MIGRATED {
            let count = h.sql_count(name)?;
            println!("    {name}: rdl sql {count}, spark {}", spark_counts[name]);
            ensure!(
                count == spark_counts[name],
                "{name}: {count} != {}",
                spark_counts[name]
            );
        }
        Ok(())
    })?;

    // 8. rerun is a no-op.
    h.step("8 rerun copies nothing", |h| {
        let (code, report) = h.run(&[], &[])?;
        let report = report.context("run report")?;
        ensure!(code == 2, "rerun exit code {code}");
        ensure!(report["objects_copied"] == 0, "rerun copied objects");
        for name in MIGRATED {
            ensure!(
                report_table(&report, name)?["status"] == "already-migrated",
                "{name} not already-migrated"
            );
        }
        Ok(())
    })?;

    // 9. the source moves on: the old plan is stale.
    let events_location_before = h.load_table("events")?["metadata-location"].clone();
    h.step("9 stale plan", |h| {
        h.spark("INSERT INTO hms.mig.events VALUES (6, 'f')")?;
        let (code, report) = h.run(&[], &[])?;
        let report = report.context("run report")?;
        ensure!(code == 2, "stale run exit code {code}");
        ensure!(
            report_table(&report, "events")?["status"] == "stale",
            "events not stale"
        );
        ensure!(
            h.load_table("events")?["metadata-location"] == events_location_before,
            "stale table changed on the target"
        );
        Ok(())
    })?;

    // 10. re-plan: resync.
    h.step("10 resync", |h| {
        let plan = h.plan()?;
        let events = table(&plan, "events")?;
        ensure!(events["status"] == "resync", "events: {events}");
        let to_copy = events["objects_to_copy"]
            .as_u64()
            .context("objects_to_copy")?;
        let total = events["object_count"].as_u64().context("object_count")?;
        ensure!(
            to_copy > 0 && to_copy < total,
            "resync should copy only new objects"
        );
        let (code, report) = h.run(&[], &[])?;
        let report = report.context("run report")?;
        ensure!(code == 2, "resync run exit code {code}");
        let events_run = report_table(&report, "events")?;
        ensure!(events_run["status"] == "resynced", "events: {events_run}");
        ensure!(
            events_run["objects_copied"].as_u64() == Some(to_copy),
            "copied != planned"
        );
        h.copied_objects += to_copy;
        let source =
            h.source_metadata(events["source_metadata_location"].as_str().context("loc")?)?;
        let target = h.load_table("events")?;
        ensure!(
            target["metadata"]["current-snapshot-id"] == source["current-snapshot-id"],
            "current snapshot after resync"
        );
        let count = h.sql_count("events")?;
        let spark = h.spark_count("events")?;
        ensure!(
            count == spark && count == 6,
            "events count {count} vs spark {spark}"
        );
        Ok(())
    })?;

    // 11. both sides written: diverged.
    h.step("11 diverged", |h| {
        let insert = h.rdl(
            &[
                "sql",
                "-e",
                "INSERT INTO mig.orders_p VALUES (100, TIMESTAMP '2026-02-01 00:00:00', 9.5, 'target')",
            ],
            &[("RDL_NAMESPACE", "mig")],
        )?;
        ensure!(
            insert.status.success(),
            "target insert failed: {}",
            String::from_utf8_lossy(&insert.stderr)
        );
        let target_location = h.load_table("orders_p")?["metadata-location"].clone();
        h.spark(
            "INSERT INTO hms.mig.orders_p VALUES (200, TIMESTAMP '2026-02-02 00:00:00', 8.5, 'source')",
        )?;
        let plan = h.plan()?;
        let orders_p = table(&plan, "orders_p")?;
        ensure!(
            orders_p["status"] == "blocked" && orders_p["reason"] == "diverged",
            "orders_p: {orders_p}"
        );
        let (code, _) = h.run(&[], &[])?;
        ensure!(code == 2, "diverged run exit code {code}");
        ensure!(
            h.load_table("orders_p")?["metadata-location"] == target_location,
            "diverged table was overwritten"
        );
        Ok(())
    })?;

    // 12. the conflict object was never touched.
    h.step("12 conflict object untouched", |h| {
        let target = S3Target::new(&h.config()?);
        let (body, meta) = h.runtime.block_on(async {
            let body = target.get("lake", &conflict_key).await;
            let meta = target.head("lake", &conflict_key).await;
            (body, meta)
        });
        let body = body.map_err(|error| anyhow::anyhow!("get: {error}"))?;
        let meta = meta
            .map_err(|error| anyhow::anyhow!("head: {error}"))?
            .context("conflict object gone")?;
        ensure!(
            body.as_ref() == CONFLICT_BODY,
            "conflict object content changed"
        );
        ensure!(meta.size == 17, "conflict object size changed");
        ensure!(
            meta.etag.as_deref() == Some(conflict_etag.as_str()),
            "ETag changed"
        );
        ensure!(
            !h.mig_tables()?.contains(&"conflict".to_owned()),
            "mig.conflict was registered"
        );
        Ok(())
    })?;

    println!("\n=== summary");
    for (name, secs) in &h.timings {
        println!("  {secs:>7.1}s  {name}");
    }
    let journal = fs::read_to_string(rdl_migrate::run::journal_path(&h.plan_path()))?;
    let (mut objects, mut bytes) = (0u64, 0u64);
    for line in journal.lines() {
        let event: Value = serde_json::from_str(line)?;
        if event["event"] == "copy" {
            objects += 1;
            bytes += event["bytes"].as_u64().unwrap_or(0);
        }
    }
    ensure!(
        objects == h.copied_objects,
        "journal copies {objects} != {}",
        h.copied_objects
    );
    println!("  copied {objects} objects, {bytes} bytes in total (journal; steps 4, 5, 10)");
    println!("  total {:.1}s", total.elapsed().as_secs_f64());
    if h.timings.is_empty() {
        bail!("no steps ran");
    }
    Ok(())
}
