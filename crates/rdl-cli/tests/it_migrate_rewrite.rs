//! T31 end-to-end path-rewrite test: Stack J (MinIO + HMS 3.1.3 + Spark 4.1 /
//! Iceberg 1.12) as the source, the R stack (`rdl up`) as the target, with
//! `--map-prefix s3://lake/hms-warehouse=s3://lake2/migrated` (new bucket and prefix).
//!
//! Run only on a development server inside `/tmp/rdl-docker.lock`, from the repository
//! root (it uses `bench/stacks/j/.env` and `deploy/.env` there). It tears down both
//! stacks on exit; the lock wrapper should also run the card's cleanup commands.
//!
//! Besides the 11 assertions of the task card it runs the card's step-4
//! investigation of Iceberg Java `rewrite_table_path` and prints its findings with
//! an `INVESTIGATION` prefix (they are not pass conditions).

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Instant,
};

use anyhow::{Context, Result, bail, ensure};
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use iceberg::spec::{DataContentType, FormatVersion, Manifest, ManifestList, ManifestStatus};
use rdl_common::{Config, VersionsLock};
use rdl_migrate::{
    store::{S3Target, TargetStore},
    target::{Lakekeeper, TargetCatalog},
};
use serde_json::Value;

const J_COMPOSE: &str = "bench/stacks/j/compose.yaml";
const SPARK_IMAGE: &str = "rdl-bench-spark:4.1.4-iceberg-1.12.0";
const HMS_URI: &str = "thrift://127.0.0.1:29083";
const MINIO: &str = "http://127.0.0.1:29000";
const RUSTFS: &str = "http://127.0.0.1:9000";
const SRC: &str = "s3://lake/hms-warehouse";
const DST: &str = "s3://lake2/migrated";
const TARGET_BUCKET: &str = "lake2";
const STAGING_BUCKET: &str = "java-staging";
/// Tables that must be rewritten (assertion 2); `v1_table` joins them when
/// step 4 finds v1 manifests rewritable.
const REWRITTEN: [&str; 4] = ["events", "orders_p", "orders_mor", "stats"];
const ALL: [&str; 7] = [
    "events",
    "orders_p",
    "orders_mor",
    "stats",
    "v1_table",
    "v3_table",
    "outside",
];

/// `(key, size, ETag)` of every object in a bucket.
type Listing = Vec<(String, i64, String)>;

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
        if code != 0 {
            eprintln!(
                "rdl {args:?} exited {code}\nstderr: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            if code == 1 {
                eprintln!("stdout: {stdout}");
            }
        }
        Ok((code, stdout))
    }

    fn plan(&self, map: bool) -> Result<Value> {
        let plan = self.plan_path();
        let plan = plan.to_str().context("plan path")?;
        let mut args = vec![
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
        ];
        let rule = format!("{SRC}={DST}");
        if map {
            args.extend(["--map-prefix", rule.as_str()]);
        }
        let (code, stdout) = self.rdl_code(&args, &[])?;
        ensure!(code == 0, "rdl migrate plan exited {code}");
        serde_json::from_str(&stdout).context("plan --json output")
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
        Ok((code, serde_json::from_str(&stdout).ok()))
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
            &[("RDL_WAREHOUSE", TARGET_BUCKET), ("RDL_NAMESPACE", "mig")],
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

    fn minio_client(&self) -> aws_sdk_s3::Client {
        s3_client(MINIO, &self.minio_user, &self.minio_password)
    }

    fn rustfs_client(&self) -> Result<aws_sdk_s3::Client> {
        let config = self.config()?;
        let (access, secret) = config.s3_credentials();
        Ok(s3_client(RUSTFS, access, secret))
    }

    fn get(&self, client: &aws_sdk_s3::Client, path: &str) -> Result<bytes::Bytes> {
        let uri = rdl_migrate::location::ObjectUri::parse(path).context("path")?;
        self.runtime.block_on(async {
            let output = client
                .get_object()
                .bucket(&uri.authority)
                .key(&uri.key)
                .send()
                .await
                .with_context(|| format!("get {path}"))?;
            Ok(output.body.collect().await?.into_bytes())
        })
    }

    fn listing(&self, client: &aws_sdk_s3::Client, bucket: &str) -> Result<Listing> {
        self.runtime.block_on(async {
            let mut objects = Vec::new();
            let mut token = None;
            loop {
                let output = client
                    .list_objects_v2()
                    .bucket(bucket)
                    .set_continuation_token(token)
                    .send()
                    .await
                    .with_context(|| format!("list {bucket}"))?;
                for object in output.contents() {
                    objects.push((
                        object.key().unwrap_or_default().to_owned(),
                        object.size().unwrap_or(-1),
                        object.e_tag().unwrap_or_default().to_owned(),
                    ));
                }
                token = output.next_continuation_token().map(str::to_owned);
                if token.is_none() {
                    objects.sort();
                    return Ok(objects);
                }
            }
        })
    }

    fn warehouse_id(&self, name: &str) -> Result<Option<String>> {
        let catalog = Lakekeeper::new(self.config()?);
        Ok(self
            .runtime
            .block_on(catalog.warehouse(name))?
            .map(|info| info.id))
    }

    fn mig_tables(&self, warehouse: &str) -> Result<Vec<String>> {
        let Some(id) = self.warehouse_id(warehouse)? else {
            return Ok(Vec::new());
        };
        let catalog = Lakekeeper::new(self.config()?);
        Ok(self
            .runtime
            .block_on(catalog.list_tables(&id))?
            .into_iter()
            .filter(|table| table.namespace == "mig")
            .map(|table| table.name)
            .collect())
    }

    /// RustFS `lake` objects, whether `lake2` exists, Lakekeeper warehouses and tables.
    fn target_state(&self) -> Result<(Listing, bool, Vec<String>)> {
        let target = S3Target::new(&self.config()?);
        let lake = self.listing(&self.rustfs_client()?, "lake")?;
        let lake2 = self
            .runtime
            .block_on(target.bucket_exists(TARGET_BUCKET))
            .map_err(|error| anyhow::anyhow!("head bucket: {error}"))?;
        let mut tables = Vec::new();
        for warehouse in ["lake", TARGET_BUCKET] {
            if let Some(id) = self.warehouse_id(warehouse)? {
                let catalog = Lakekeeper::new(self.config()?);
                for table in self.runtime.block_on(catalog.list_tables(&id))? {
                    tables.push(format!("{warehouse}.{}.{}", table.namespace, table.name));
                }
                tables.push(format!("warehouse {warehouse}"));
            }
        }
        tables.sort();
        Ok((lake, lake2, tables))
    }

    fn load_table(&self, table: &str) -> Result<Value> {
        let config = self.config()?;
        let id = self
            .warehouse_id(TARGET_BUCKET)?
            .context("lake2 warehouse")?;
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
        let bytes = self.get(&self.minio_client(), location)?;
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

fn s3_client(endpoint: &str, access: &str, secret: &str) -> aws_sdk_s3::Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .region(Region::new("us-east-1"))
        .force_path_style(true)
        .credentials_provider(Credentials::new(access, secret, None, None, "it"))
        .build();
    aws_sdk_s3::Client::from_conf(config)
}

fn map(path: &str) -> String {
    path.strip_prefix(SRC)
        .map(|rest| format!("{DST}{rest}"))
        .unwrap_or_else(|| path.to_owned())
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

/// Snapshot id -> sequence number.
fn snapshot_sequences(metadata: &Value) -> BTreeMap<i64, i64> {
    metadata["snapshots"]
        .as_array()
        .map(|snapshots| {
            snapshots
                .iter()
                .filter_map(|s| {
                    Some((
                        s["snapshot-id"].as_i64()?,
                        s["sequence-number"].as_i64().unwrap_or(0),
                    ))
                })
                .collect()
        })
        .unwrap_or_default()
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
CREATE TABLE hms.mig.stats (id BIGINT, v STRING) USING iceberg;
INSERT INTO hms.mig.stats VALUES (1, 'a'), (2, 'b');
INSERT INTO hms.mig.stats VALUES (3, 'c');
CALL hms.system.compute_table_stats(table => 'mig.stats');
CREATE TABLE hms.mig.v1_table (id BIGINT, p INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version'='1');
INSERT INTO hms.mig.v1_table VALUES (1, 1), (2, 2);
INSERT INTO hms.mig.v1_table VALUES (3, 1), (4, 3);
CALL hms.system.rewrite_manifests('mig.v1_table');
DELETE FROM hms.mig.v1_table WHERE p = 3;
CREATE TABLE hms.mig.v3_table (id BIGINT) USING iceberg TBLPROPERTIES ('format-version'='3');
INSERT INTO hms.mig.v3_table VALUES (1), (2);
CREATE TABLE hms.mig.outside (id BIGINT) USING iceberg LOCATION 's3://lake/elsewhere/outside';
INSERT INTO hms.mig.outside VALUES (1);
";

/// Every manifest of the current snapshot of a table: `(path, length in the list, entries)`.
type ManifestDump = Vec<(
    String,
    i64,
    Vec<(ManifestStatus, DataContentType, String, Option<String>)>,
)>;

fn dump_manifests(h: &Harness, metadata: &Value) -> Result<ManifestDump> {
    let client = h.minio_client();
    let version = match metadata["format-version"].as_i64() {
        Some(1) => FormatVersion::V1,
        Some(3) => FormatVersion::V3,
        _ => FormatVersion::V2,
    };
    let current = metadata["current-snapshot-id"].as_i64();
    let list_path = metadata["snapshots"]
        .as_array()
        .and_then(|snapshots| {
            snapshots
                .iter()
                .find(|s| s["snapshot-id"].as_i64() == current)
        })
        .and_then(|s| s["manifest-list"].as_str())
        .context("current manifest list")?
        .to_owned();
    let list = ManifestList::parse_with_version(&h.get(&client, &list_path)?, version)?;
    let mut out = Vec::new();
    for entry in list.entries() {
        let manifest = Manifest::parse_avro(&h.get(&client, &entry.manifest_path)?)?;
        out.push((
            entry.manifest_path.clone(),
            entry.manifest_length,
            manifest
                .entries()
                .iter()
                .map(|e| {
                    (
                        e.status,
                        e.content_type(),
                        e.file_path().to_owned(),
                        e.data_file().referenced_data_file(),
                    )
                })
                .collect(),
        ));
    }
    Ok(out)
}

fn basename(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// Step 4 of the card: Iceberg Java `rewrite_table_path` on `mig.orders_mor`, and the
/// v1 table's EXISTING entries. Writes only to the separate MinIO bucket
/// `java-staging`. Prints `INVESTIGATION` lines; not a pass condition.
fn investigate(h: &Harness) -> Result<()> {
    let client = h.minio_client();
    h.runtime.block_on(async {
        client
            .create_bucket()
            .bucket(STAGING_BUCKET)
            .send()
            .await
            .context("create staging bucket")
    })?;
    let log: Vec<String> = h
        .spark("SELECT file FROM hms.mig.orders_mor.metadata_log_entries ORDER BY timestamp")?
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with("s3://"))
        .map(str::to_owned)
        .collect();
    let current = log.last().context("metadata log")?.clone();
    let metadata = h.source_metadata(&current)?;

    // 1. Does Spark write referenced_data_file on v2 position deletes?
    let source = dump_manifests(h, &metadata)?;
    for (path, _, entries) in &source {
        for (status, content, file, referenced) in entries {
            if *content == DataContentType::PositionDeletes {
                println!(
                    "INVESTIGATION 1 source delete manifest {}: {status:?} {} referenced_data_file={referenced:?}",
                    basename(path),
                    basename(file)
                );
            }
        }
    }

    // 2. Full rewrite_table_path: is referenced_data_file rewritten?
    let full = h.spark(&format!(
        "CALL hms.system.rewrite_table_path(table => 'mig.orders_mor', source_prefix => '{SRC}', \
         target_prefix => 's3://lake/java-rewrite', staging_location => 's3://{STAGING_BUCKET}/full/')"
    ))?;
    println!("INVESTIGATION 2 rewrite_table_path: {}", full.trim());
    let staged = h.listing(&client, STAGING_BUCKET)?;
    let mut full_sizes = BTreeMap::new();
    for (key, size, _) in &staged {
        if key.starts_with("full/") {
            full_sizes.insert(basename(key).to_owned(), *size);
        }
        if !key.starts_with("full/") || !key.ends_with(".avro") {
            continue;
        }
        let Ok(manifest) =
            Manifest::parse_avro(&h.get(&client, &format!("s3://{STAGING_BUCKET}/{key}"))?)
        else {
            continue;
        };
        for entry in manifest.entries() {
            if entry.content_type() == DataContentType::PositionDeletes {
                let referenced = entry.data_file().referenced_data_file();
                println!(
                    "INVESTIGATION 2 staged delete manifest {}: path={} referenced_data_file={referenced:?} (old prefix kept: {})",
                    basename(key),
                    entry.file_path(),
                    referenced.as_deref().is_some_and(|r| r.starts_with(SRC))
                );
            }
        }
    }

    // 3. Incremental rewrite from the version after the INSERT.
    let start = log.get(1).context("metadata log has no second entry")?;
    let incremental = h.spark(&format!(
        "CALL hms.system.rewrite_table_path(table => 'mig.orders_mor', source_prefix => '{SRC}', \
         target_prefix => 's3://lake/java-rewrite', start_version => '{}', \
         staging_location => 's3://{STAGING_BUCKET}/incr/')",
        basename(start)
    ))?;
    println!(
        "INVESTIGATION 3 incremental from {}: {}",
        basename(start),
        incremental.trim()
    );
    let staged = h.listing(&client, STAGING_BUCKET)?;
    let incr: BTreeSet<String> = staged
        .iter()
        .filter(|(key, _, _)| key.starts_with("incr/"))
        .map(|(key, _, _)| basename(key).to_owned())
        .collect();
    let source_lengths: BTreeMap<String, i64> = source
        .iter()
        .map(|(path, length, _)| (basename(path).to_owned(), *length))
        .collect();
    let current_list = metadata["snapshots"]
        .as_array()
        .and_then(|snapshots| {
            snapshots
                .iter()
                .find(|s| s["snapshot-id"] == metadata["current-snapshot-id"])
        })
        .and_then(|s| s["manifest-list"].as_str())
        .context("current manifest list")?;
    let staged_list = staged
        .iter()
        .find(|(key, _, _)| key.starts_with("incr/") && basename(key) == basename(current_list))
        .context("incremental staging has no current manifest list")?;
    let list = ManifestList::parse_with_version(
        &h.get(&client, &format!("s3://{STAGING_BUCKET}/{}", staged_list.0))?,
        FormatVersion::V2,
    )?;
    for entry in list.entries() {
        let name = basename(&entry.manifest_path).to_owned();
        println!(
            "INVESTIGATION 3 manifest {name}: rewritten in this run: {}; length in new list {}; source length {:?}; length after full rewrite {:?}",
            incr.contains(&name),
            entry.manifest_length,
            source_lengths.get(&name),
            full_sizes.get(&name)
        );
    }

    // v1 table: EXISTING entries in its manifests.
    let v1_location = h
        .spark("SELECT file FROM hms.mig.v1_table.metadata_log_entries ORDER BY timestamp")?
        .lines()
        .map(str::trim)
        .rfind(|line| line.starts_with("s3://"))
        .context("v1 metadata")?
        .to_owned();
    let v1 = dump_manifests(h, &h.source_metadata(&v1_location)?)?;
    let count = |status: ManifestStatus| {
        v1.iter()
            .flat_map(|(_, _, entries)| entries)
            .filter(|(s, ..)| *s == status)
            .count()
    };
    println!(
        "INVESTIGATION v1 v1_table current snapshot: {} manifests, ADDED {}, EXISTING {}, DELETED {}",
        v1.len(),
        count(ManifestStatus::Added),
        count(ManifestStatus::Existing),
        count(ManifestStatus::Deleted)
    );
    Ok(())
}

/// Assertion 5 for one table.
fn check_catalog_view(h: &Harness, plan: &Value, name: &str) -> Result<()> {
    let planned = table(plan, name)?;
    let location = planned["source_metadata_location"]
        .as_str()
        .context("source location")?;
    let source = h.source_metadata(location)?;
    let loaded = h.load_table(name)?;
    let target = &loaded["metadata"];
    let metadata_location = loaded["metadata-location"].as_str().context("location")?;
    ensure!(
        metadata_location.starts_with(&format!("{DST}/")) && metadata_location == map(location),
        "{name} metadata-location {metadata_location}"
    );
    let table_location = target["location"].as_str().context("table location")?;
    ensure!(
        table_location.starts_with(&format!("{DST}/"))
            && Some(table_location) == source["location"].as_str().map(map).as_deref(),
        "{name} location {table_location}"
    );
    for key in [
        "table-uuid",
        "current-snapshot-id",
        "current-schema-id",
        "default-spec-id",
        "last-sequence-number",
    ] {
        ensure!(
            target[key] == source[key],
            "{name} {key}: {} != {}",
            target[key],
            source[key]
        );
    }
    ensure!(
        snapshot_sequences(target) == snapshot_sequences(&source),
        "{name} snapshots / sequence numbers"
    );
    ensure!(target["refs"] == source["refs"], "{name} refs");
    let stats = |metadata: &Value| -> Vec<(String, i64)> {
        metadata["statistics"]
            .as_array()
            .map(|list| {
                list.iter()
                    .map(|s| {
                        (
                            s["statistics-path"].as_str().unwrap_or_default().to_owned(),
                            s["file-size-in-bytes"].as_i64().unwrap_or(-1),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default()
    };
    let expected: Vec<(String, i64)> = stats(&source)
        .into_iter()
        .map(|(path, size)| (map(&path), size))
        .collect();
    ensure!(stats(target) == expected, "{name} statistics");
    let rustfs = h.rustfs_client()?;
    for (path, size) in &expected {
        ensure!(
            h.get(&rustfs, path)?.len() as i64 == *size,
            "{name} statistics file size {path}"
        );
    }
    Ok(())
}

/// Assertion 8: Iceberg Java (Spark 4.1 / Iceberg 1.12 from the Stack J image) reads
/// each table's mapped metadata.json and every file it references from RustFS.
///
/// The image has no `hadoop-aws`, so `spark.read.format("iceberg").load("s3://...")`
/// (HadoopTables → HadoopFileIO) cannot reach S3. Instead each mapped metadata.json is
/// downloaded byte-for-byte into a local Hadoop-catalog layout (`<wh>/m/<table>/metadata/
/// v1.metadata.json` + `version-hint.text`); the catalog uses `ResolvingFileIO`, so
/// Spark reads that file locally and the manifest lists, manifests, data files and
/// position delete files from RustFS with `S3FileIO`.
fn java_counts(h: &Harness, tables: &[&str]) -> Result<BTreeMap<String, i64>> {
    let config = h.config()?;
    let (access, secret) = config.s3_credentials();
    let rustfs = h.rustfs_client()?;
    let warehouse = h.work.path().join(format!("java-wh-{}", tables.join("-")));
    let mut sql = String::new();
    for name in tables {
        let loaded = h.load_table(name)?;
        let location = loaded["metadata-location"].as_str().context("location")?;
        let bytes = h.get(&rustfs, location)?;
        let file = if bytes.starts_with(&[0x1F, 0x8B]) {
            "v1.gz.metadata.json"
        } else {
            "v1.metadata.json"
        };
        let dir = warehouse.join("m").join(name).join("metadata");
        fs::create_dir_all(&dir)?;
        fs::write(dir.join(file), &bytes)?;
        fs::write(dir.join("version-hint.text"), "1")?;
        sql.push_str(&format!(
            "SELECT 'RDLCOUNT', '{name}', count(*) FROM chk.m.{name};\n"
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fn open_up(path: &Path) -> std::io::Result<()> {
            let mode = if path.is_dir() { 0o755 } else { 0o644 };
            fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
            if path.is_dir() {
                for entry in fs::read_dir(path)? {
                    open_up(&entry?.path())?;
                }
            }
            Ok(())
        }
        fs::set_permissions(h.work.path(), fs::Permissions::from_mode(0o755))?;
        open_up(&warehouse)?;
    }
    let mount = format!("{}:/wh:ro", warehouse.display());
    let output = Command::new("docker")
        .args(["run", "--rm", "--network", "host"])
        .args(["-e", &format!("AWS_ACCESS_KEY_ID={access}")])
        .args(["-e", &format!("AWS_SECRET_ACCESS_KEY={secret}")])
        .args(["-e", "AWS_REGION=us-east-1"])
        .args(["-v", &mount])
        .args(["--entrypoint", "/opt/spark/bin/spark-sql", SPARK_IMAGE])
        .args(["-S", "--master", "local[2]"])
        .args([
            "--conf",
            "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            "--conf",
            "spark.sql.catalog.chk=org.apache.iceberg.spark.SparkCatalog",
            "--conf",
            "spark.sql.catalog.chk.type=hadoop",
            "--conf",
            "spark.sql.catalog.chk.warehouse=file:///wh",
            "--conf",
            "spark.sql.catalog.chk.io-impl=org.apache.iceberg.io.ResolvingFileIO",
            "--conf",
            &format!("spark.sql.catalog.chk.s3.endpoint={RUSTFS}"),
            "--conf",
            "spark.sql.catalog.chk.s3.path-style-access=true",
            "--conf",
            "spark.sql.catalog.chk.client.region=us-east-1",
            "-e",
            &sql,
        ])
        .output()
        .context("docker run spark-sql")?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    if !output.status.success() {
        bail!(
            "Java reader failed:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let mut counts = BTreeMap::new();
    for line in stdout.lines() {
        let fields: Vec<&str> = line.split('\t').map(str::trim).collect();
        if let ["RDLCOUNT", name, count] = fields.as_slice() {
            counts.insert((*name).to_owned(), count.parse()?);
        }
    }
    ensure!(
        counts.len() == tables.len(),
        "Java reader returned {counts:?}:\n{stdout}"
    );
    Ok(counts)
}

#[test]
#[ignore = "requires Docker, Stack J images and the R stack; run on a dev server inside /tmp/rdl-docker.lock"]
fn it_migrate_rewrite() -> Result<()> {
    let total = Instant::now();
    let mut h = Harness::new()?;

    // --- Source: Stack J ---
    h.step("source: start Stack J", |h| {
        let _ = h.j(&["--profile", "seed", "down", "-v", "--remove-orphans"]);
        h.write_j_env()?;
        h.j_ok(&["up", "-d", "--wait", "--wait-timeout", "600"])?;
        Ok(())
    })?;
    h.step("source: create tables with Spark", |h| {
        h.spark(SETUP_SQL).map(|_| ())
    })?;
    let mut spark_counts = BTreeMap::new();
    let mut spark_snapshots = BTreeMap::new();
    h.step("source: record counts and snapshots", |h| {
        for name in ALL {
            spark_counts.insert(name, h.spark_count(name)?);
            spark_snapshots.insert(name, h.spark_snapshots(name)?);
        }
        println!("    spark counts {spark_counts:?}");
        for (name, snapshots) in &spark_snapshots {
            println!("    {name} snapshots {snapshots:?}");
        }
        ensure!(
            spark_counts["orders_mor"] == 4,
            "orders_mor must have 4 rows"
        );
        ensure!(
            spark_snapshots["events"].len() == 3,
            "events must have 3 snapshots"
        );
        Ok(())
    })?;
    h.step("4 investigation: Iceberg Java rewrite_table_path", |h| {
        if let Err(error) = investigate(h) {
            println!("INVESTIGATION failed (not a pass condition): {error:#}");
        }
        Ok(())
    })?;
    let minio = h.minio_client();
    let source_start = h.listing(&minio, "lake")?;
    println!("    source lake bucket: {} objects", source_start.len());

    // --- Target: R stack ---
    h.step("target: rdl up", |h| {
        let output = h.rdl(&["up", "--timeout", "180"], &[])?;
        ensure!(
            output.status.success(),
            "rdl up failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    })?;

    // 1. Identity plan: everything is a plain copy.
    h.step("1 plan without --map-prefix", |h| {
        let plan = h.plan(false)?;
        for name in ALL {
            let t = table(&plan, name)?;
            ensure!(
                t["status"] == "ready" && t["action"] == "copy",
                "{name}: {t}"
            );
        }
        ensure!(
            !plan.to_string().contains("rewrite-required"),
            "identity plan mentions rewrite-required"
        );
        Ok(())
    })?;

    // 2. Mapped plan, read-only.
    let before = h.target_state()?;
    let plan = h.step("2 plan with --map-prefix", |h| {
        let plan = h.plan(true)?;
        for name in REWRITTEN {
            let t = table(&plan, name)?;
            ensure!(
                t["status"] == "ready" && t["action"] == "rewrite",
                "{name}: {t}"
            );
        }
        let v3 = table(&plan, "v3_table")?;
        ensure!(
            v3["status"] == "blocked" && v3["reason"] == "rewrite-unsupported:format-v3",
            "v3_table: {v3}"
        );
        let outside = table(&plan, "outside")?;
        ensure!(
            outside["status"] == "blocked" && outside["reason"] == "unmapped-path",
            "outside: {outside}"
        );
        let v1 = table(&plan, "v1_table")?;
        println!("    v1_table: {} {}", v1["status"], v1["reason"]);
        ensure!(
            (v1["status"] == "ready" && v1["action"] == "rewrite")
                || v1["reason"] == "rewrite-unsupported:format-v1",
            "v1_table: {v1}"
        );
        println!(
            "    summary: {} rewrite objects, {} bytes of position delete files read",
            plan["summary"]["rewrite_objects"], plan["summary"]["position_delete_bytes_read"]
        );
        Ok(plan)
    })?;
    h.step("2 plan is read-only", |h| {
        ensure!(
            h.target_state()? == before,
            "plan changed RustFS or Lakekeeper"
        );
        Ok(())
    })?;
    let mut migrated: Vec<&str> = REWRITTEN.to_vec();
    if table(&plan, "v1_table")?["status"] == "ready" {
        migrated.push("v1_table");
    }
    let total_rewrites = plan["summary"]["rewrite_objects"]
        .as_u64()
        .context("rewrite_objects")?;

    // 3. Interrupted run, inside the manifest phase of the first rewrite table.
    let first = plan["tables"]
        .as_array()
        .context("tables")?
        .iter()
        .find(|t| t["status"] == "ready" && t["action"] == "rewrite")
        .context("no rewrite table")?;
    let position_deletes = first["objects"]
        .as_array()
        .context("objects")?
        .iter()
        .filter(|o| o["position_delete"] == true)
        .count() as u64;
    let fail_after =
        first["verbatim_count"].as_u64().context("verbatim_count")? + position_deletes + 1;
    h.step("3 run interrupted in the manifest phase", |h| {
        let n = fail_after.to_string();
        let (code, _) = h.run(
            &["--concurrency", "1"],
            &[("RDL_MIGRATE_FAIL_AFTER_OBJECTS", &n)],
        )?;
        ensure!(code == 1, "interrupted run exit code {code}");
        ensure!(
            h.mig_tables(TARGET_BUCKET)?.is_empty(),
            "tables registered after interruption"
        );
        let journal = fs::read_to_string(rdl_migrate::run::journal_path(&h.plan_path()))?;
        let last: Value = serde_json::from_str(journal.lines().last().context("journal")?)?;
        println!("    interrupted after {n} objects; last journal event {last}");
        ensure!(
            last["event"] == "rewrite" && last["kind"] == "manifest",
            "interruption is not in the manifest phase: {last}"
        );
        Ok(())
    })?;

    // 4. Resume.
    h.step("4 run resumes", |h| {
        let (code, report) = h.run(&[], &[])?;
        let report = report.context("run report")?;
        ensure!(code == 2, "run exit code {code}");
        ensure!(
            !report.to_string().contains("target-object-conflict"),
            "conflict on resume: {report}"
        );
        let rewritten = report["objects_rewritten"].as_u64().unwrap_or(0);
        println!("    rewrote {rewritten} of {total_rewrites} rewrite objects in this run");
        ensure!(rewritten < total_rewrites, "resume rewrote everything again");
        for name in &migrated {
            let t = report_table(&report, name)?;
            ensure!(t["status"] == "migrated", "{name}: {t}");
            println!(
                "    {name}: rewrote {} ({} bytes), present {}, copied {}, rewrite {} ms, read-back {} ms",
                t["objects_rewritten"], t["bytes_rewritten"], t["rewritten_present"],
                t["objects_copied"], t["rewrite_ms"], t["readback_ms"]
            );
        }
        Ok(())
    })?;

    // 5–8.
    let check =
        |h: &mut Harness, names: &[&str], counts: &BTreeMap<&str, i64>, tag: &str| -> Result<()> {
            h.step(&format!("5 loadTable{tag}"), |h| {
                for name in names {
                    check_catalog_view(h, &plan_for(h)?, name)?;
                }
                Ok(())
            })?;
            h.step(&format!("6 validate --level sample{tag}"), |h| {
                let plan = h.plan_path();
                let (code, stdout) = h.rdl_code(
                    &[
                        "migrate",
                        "validate",
                        plan.to_str().context("plan")?,
                        "--level",
                        "sample",
                    ],
                    &[],
                )?;
                println!("{stdout}");
                ensure!(code == 0, "validate exit code {code}");
                Ok(())
            })?;
            h.step(&format!("7 rdl sql counts{tag}"), |h| {
                for name in names {
                    let count = h.sql_count(name)?;
                    println!("    {name}: rdl sql {count}, spark {}", counts[name]);
                    ensure!(count == counts[name], "{name}: {count} != {}", counts[name]);
                }
                Ok(())
            })?;
            h.step(
                &format!("8 Iceberg Java reads the rewritten tables{tag}"),
                |h| {
                    let java = java_counts(h, names)?;
                    for name in names {
                        println!(
                            "    {name}: Java {} , spark source {}",
                            java[*name], counts[name]
                        );
                        ensure!(
                            java[*name] == counts[name],
                            "{name}: Java {} != {}",
                            java[*name],
                            counts[name]
                        );
                    }
                    Ok(())
                },
            )?;
            Ok(())
        };
    check(&mut h, &migrated, &spark_counts, "")?;

    // 9. The source moves on: the old plan is stale.
    let source_before_delete = h.listing(&minio, "lake")?;
    ensure!(
        source_before_delete == source_start,
        "the source bucket changed before step 9"
    );
    let mor_before = h.load_table("orders_mor")?["metadata-location"].clone();
    h.step("9 stale plan", |h| {
        h.spark("DELETE FROM hms.mig.orders_mor WHERE id = 4")?;
        let (code, report) = h.run(&[], &[])?;
        let report = report.context("run report")?;
        ensure!(code == 2, "stale run exit code {code}");
        ensure!(
            report_table(&report, "orders_mor")?["status"] == "stale",
            "orders_mor not stale"
        );
        ensure!(
            h.load_table("orders_mor")?["metadata-location"] == mor_before,
            "stale table changed on the target"
        );
        Ok(())
    })?;
    let source_after_delete = h.listing(&minio, "lake")?;
    spark_counts.insert("orders_mor", h.spark_count("orders_mor")?);

    // 10. Re-plan: resync with incremental rewriting.
    h.step("10 resync", |h| {
        let plan = h.plan(true)?;
        let mor = table(&plan, "orders_mor")?;
        ensure!(mor["status"] == "resync", "orders_mor: {mor}");
        let to_rewrite = mor["objects_to_rewrite"]
            .as_u64()
            .context("objects_to_rewrite")?;
        let rewrite_count = mor["rewrite_count"].as_u64().context("rewrite_count")?;
        println!("    orders_mor: {to_rewrite} of {rewrite_count} rewrite objects are new");
        ensure!(
            to_rewrite > 0 && to_rewrite < rewrite_count,
            "resync should rewrite only new files"
        );
        let (code, report) = h.run(&[], &[])?;
        let report = report.context("run report")?;
        ensure!(code == 2, "resync run exit code {code}");
        let run = report_table(&report, "orders_mor")?;
        ensure!(run["status"] == "resynced", "orders_mor: {run}");
        ensure!(
            run["objects_rewritten"].as_u64() == Some(to_rewrite)
                && run["rewritten_present"].as_u64() == Some(rewrite_count - to_rewrite),
            "orders_mor rewrote other than the new files: {run}"
        );
        let journal = fs::read_to_string(rdl_migrate::run::journal_path(&h.plan_path()))?;
        let kinds: Vec<String> = journal
            .lines()
            .rev()
            .take(to_rewrite as usize * 4)
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|e| e["event"] == "rewrite" && e["table"] == "mig.orders_mor")
            .map(|e| format!("{}", e["kind"]))
            .collect();
        println!("    rewritten in resync: {kinds:?}");
        Ok(())
    })?;
    check(
        &mut h,
        &["orders_mor"],
        &spark_counts,
        " (orders_mor after resync)",
    )?;

    // 11. The source was only read.
    h.step("11 source unchanged", |h| {
        let end = h.listing(&minio, "lake")?;
        ensure!(end == source_after_delete, "the source bucket changed after step 9");
        println!(
            "    lake bucket identical from start to step 9 ({} objects) and from step 9 to end ({} objects)",
            source_start.len(),
            end.len()
        );
        Ok(())
    })?;

    println!("\n=== summary");
    for (name, secs) in &h.timings {
        println!("  {secs:>7.1}s  {name}");
    }
    let journal = fs::read_to_string(rdl_migrate::run::journal_path(&h.plan_path()))?;
    let (mut copies, mut copy_bytes, mut rewrites, mut rewrite_bytes, mut source_bytes) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    let (mut rewrite_ms, mut readback_ms) = (0u64, 0u64);
    for line in journal.lines() {
        let event: Value = serde_json::from_str(line)?;
        match event["event"].as_str() {
            Some("copy") => {
                copies += 1;
                copy_bytes += event["bytes"].as_u64().unwrap_or(0);
            }
            Some("rewrite") => {
                rewrites += 1;
                rewrite_bytes += event["bytes"].as_u64().unwrap_or(0);
                source_bytes += event["source_bytes"].as_u64().unwrap_or(0);
            }
            Some("table") => {
                rewrite_ms += event["rewrite_ms"].as_u64().unwrap_or(0);
                readback_ms += event["readback_ms"].as_u64().unwrap_or(0);
            }
            _ => {}
        }
    }
    println!(
        "  copied {copies} objects ({copy_bytes} bytes); rewrote {rewrites} objects ({source_bytes} source bytes -> {rewrite_bytes} bytes)"
    );
    println!("  rewriting {rewrite_ms} ms, of which read-back checks {readback_ms} ms");
    println!("  total {:.1}s", total.elapsed().as_secs_f64());
    Ok(())
}

/// The plan currently on disk.
fn plan_for(h: &Harness) -> Result<Value> {
    Ok(serde_json::from_slice(&fs::read(h.plan_path())?)?)
}
