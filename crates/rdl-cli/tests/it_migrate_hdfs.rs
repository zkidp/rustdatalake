//! T32 end-to-end HDFS source migration test: Hadoop 3.5.0 (HA nameservice
//! `rdlns` with `nn1` dead and `nn2` active) + HMS 3.1.3 + Spark 4.1 / Iceberg
//! 1.12 as the source, the R stack (`rdl up`) as the target, with
//! `--map-prefix hdfs://rdlns/warehouse=s3://lake/hdfs-migrated`.
//!
//! Run only on `rdl-dev` inside `/tmp/rdl-docker.lock`, from the repository
//! root. It tears down both stacks on exit; the lock wrapper must also run the
//! card's cleanup commands.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Instant,
};

use anyhow::{Context, Result, bail, ensure};
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use rdl_common::{Config, VersionsLock};
use rdl_migrate::{
    hdfs::HdfsSource,
    location::ObjectUri,
    store::SourceStore,
    target::{Lakekeeper, TargetCatalog},
};
use serde_json::Value;

const HDFS_COMPOSE: &str = "crates/rdl-cli/tests/stacks/hdfs/compose.yaml";
const SPARK_IMAGE: &str = "rdl-bench-spark:4.1.4-iceberg-1.12.0";
const HMS_URI: &str = "thrift://127.0.0.1:29084";
const RUSTFS: &str = "http://127.0.0.1:9000";
const SRC: &str = "hdfs://rdlns/warehouse";
const DST: &str = "s3://lake/hdfs-migrated";
const TARGET_BUCKET: &str = "lake";
const MIGRATED: [&str; 4] = ["events", "orders_p", "orders_mor", "big"];
const ALL_ICEBERG: [&str; 5] = ["events", "orders_p", "orders_mor", "big", "outside"];
const BIG_THRESHOLD_BYTES: u64 = 64 * 1024 * 1024;
const TOKEN_SENTINEL: &str = "RDL_T32_DUMMY_TOKEN_CONTENT_DO_NOT_LOG_9f8e7d6c";

/// `(key, size, ETag)` of every object in a bucket.
type Listing = Vec<(String, i64, String)>;
/// `path -> (size, mtime)` of regular files from `hdfs dfs -ls -R /`.
type HdfsBaseline = BTreeMap<String, (u64, String)>;

struct Harness {
    repo: PathBuf,
    work: tempfile::TempDir,
    host_conf_dir: PathBuf,
    broken_conf_dir: PathBuf,
    token_file: PathBuf,
    runtime: tokio::runtime::Runtime,
    timings: Vec<(String, f64)>,
    captured_logs: Vec<String>,
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = self.hdfs_compose(&["down", "-v", "--remove-orphans"]);
        let _ = self.rdl(&["down", "--volumes", "--yes"], &[]);
    }
}

impl Harness {
    fn new() -> Result<Self> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let work = tempfile::tempdir()?;
        let host_conf_dir = work.path().join("hadoop-conf-host");
        let broken_conf_dir = work.path().join("hadoop-conf-broken");
        fs::create_dir_all(&host_conf_dir)?;
        fs::create_dir_all(&broken_conf_dir)?;
        write_host_hadoop_conf(&host_conf_dir, "127.0.0.1:28021", "127.0.0.1:28020")?;
        write_host_hadoop_conf(&broken_conf_dir, "127.0.0.1:28021", "127.0.0.1:28022")?;

        let token_file = work.path().join("dummy-token");
        fs::write(&token_file, TOKEN_SENTINEL)?;

        Ok(Self {
            repo,
            work,
            host_conf_dir,
            broken_conf_dir,
            token_file,
            runtime: tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?,
            timings: Vec::new(),
            captured_logs: Vec::new(),
        })
    }

    fn plan_path(&self) -> PathBuf {
        self.work.path().join("plan.json")
    }

    fn hdfs_compose(&self, args: &[&str]) -> Result<Output> {
        Command::new("docker")
            .current_dir(&self.repo)
            .args(["compose", "-f", HDFS_COMPOSE])
            .args(args)
            .output()
            .context("run docker compose for HDFS test stack")
    }

    fn hdfs_compose_ok(&self, args: &[&str]) -> Result<Output> {
        let output = self.hdfs_compose(args)?;
        ensure!(
            output.status.success(),
            "docker compose {args:?} failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(output)
    }

    fn write_hdfs_env(&self) -> Result<()> {
        let lock = VersionsLock::read(&self.repo)?;
        let credentials = rdl_common::generate_credentials()?;
        let mut env = String::new();
        for (key, image) in [
            ("HADOOP_IMAGE", "hadoop_test"),
            ("POSTGRES_IMAGE", "postgres"),
            ("HIVE_METASTORE_IMAGE", "hive_metastore"),
            ("SPARK_IMAGE", "spark"),
        ] {
            env.push_str(&format!("{key}={}\n", lock.image(image)?));
        }
        env.push_str("POSTGRES_USER=rdl\n");
        env.push_str(&format!(
            "POSTGRES_PASSWORD={}\n",
            credentials["POSTGRES_PASSWORD"]
        ));
        fs::write(self.repo.join("crates/rdl-cli/tests/stacks/hdfs/.env"), env)?;
        Ok(())
    }

    fn spark(&self, sql: &str) -> Result<String> {
        let output = self.hdfs_compose(&[
            "exec",
            "-T",
            "spark",
            "/opt/spark/bin/spark-sql",
            "--properties-file",
            "/etc/rdl-spark/hdfs.conf",
            "-S",
            "-e",
            sql,
        ])?;
        ensure!(
            output.status.success(),
            "spark-sql failed for {sql}:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(String::from_utf8(output.stdout)?)
    }

    fn spark_count(&self, table: &str) -> Result<i64> {
        let out = self.spark(&format!("SELECT count(*) FROM hms.hmig.{table}"))?;
        out.lines()
            .filter_map(|line| line.trim().parse::<i64>().ok())
            .next_back()
            .with_context(|| format!("no count in spark output: {out}"))
    }

    fn spark_snapshots(&self, table: &str) -> Result<BTreeSet<i64>> {
        let out = self.spark(&format!(
            "SELECT snapshot_id FROM hms.hmig.{table}.snapshots"
        ))?;
        Ok(out
            .lines()
            .filter_map(|line| line.trim().parse::<i64>().ok())
            .collect())
    }

    /// Return all HDFS paths (`/...`) referenced by Spark's metadata tables for `table`.
    fn spark_table_hdfs_paths(&self, table: &str) -> Result<BTreeSet<String>> {
        let sql = format!(
            "SELECT file_path FROM hms.hmig.{table}.files;\n\
             SELECT manifest_list FROM hms.hmig.{table}.snapshots;\n\
             SELECT path FROM hms.hmig.{table}.manifests;\n\
             SELECT file FROM hms.hmig.{table}.metadata_log_entries;"
        );
        let out = self.spark(&sql)?;
        let mut paths = BTreeSet::new();
        for line in out.lines() {
            let trimmed = line.trim();
            if let Some(uri) = ObjectUri::parse(trimmed)
                && uri.scheme == "hdfs"
            {
                paths.insert(format!("/{}", uri.key.trim_start_matches('/')));
            }
        }
        Ok(paths)
    }

    fn hdfs_ls_recursive(&self) -> Result<HdfsBaseline> {
        let output = self.hdfs_compose_ok(&[
            "exec",
            "-T",
            "namenode",
            "/opt/hadoop/bin/hdfs",
            "dfs",
            "-ls",
            "-R",
            "/",
        ])?;
        let stdout = String::from_utf8(output.stdout)?;
        let mut files = BTreeMap::new();
        for line in stdout.lines() {
            let trimmed = line.trim();
            if !trimmed.starts_with('-') {
                continue;
            }
            // Format: -rw-r--r-- 1 hadoop supergroup <size> <YYYY-MM-DD> <HH:MM> <path>
            let parts: Vec<&str> = trimmed.split_whitespace().collect();
            if parts.len() >= 8 {
                let size: u64 = parts[4]
                    .parse()
                    .with_context(|| format!("parse size in line: {line}"))?;
                let mtime = format!("{} {}", parts[5], parts[6]);
                let path = parts[7..].join(" ");
                files.insert(path, (size, mtime));
            }
        }
        Ok(files)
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
            "RDL_MIGRATE_SOURCE_ACCESS_KEY_ID",
            "RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY",
            "RDL_MIGRATE_SOURCE_SESSION_TOKEN",
            "HADOOP_CONF_DIR",
            "HADOOP_HOME",
        ] {
            command.env_remove(key);
        }
        command
            .env("HADOOP_USER_NAME", "hadoop")
            .env("HADOOP_TOKEN_FILE_LOCATION", &self.token_file);
        for (key, value) in env {
            command.env(key, value);
        }
        command.output().context("execute rdl")
    }

    fn rdl_code(&mut self, args: &[&str], env: &[(&str, &str)]) -> Result<(i32, String, String)> {
        let output = self.rdl(args, env)?;
        let code = output.status.code().unwrap_or(-1);
        let stdout = String::from_utf8(output.stdout)?;
        let stderr = String::from_utf8(output.stderr)?;
        self.captured_logs.push(stdout.clone());
        self.captured_logs.push(stderr.clone());
        if code != 0 {
            eprintln!("rdl {args:?} exited {code}\nstderr: {stderr}");
            if code == 1 {
                eprintln!("stdout: {stdout}");
            }
        }
        Ok((code, stdout, stderr))
    }

    fn plan(&mut self, conf_dir: &Path, map: bool) -> Result<(i32, String, String)> {
        let plan = self.plan_path();
        let plan_str = plan.to_str().context("plan path")?.to_owned();
        let conf_str = conf_dir.to_str().context("conf path")?.to_owned();
        let rule = format!("{SRC}={DST}");
        let mut args = vec![
            "migrate",
            "plan",
            "--hms-uri",
            HMS_URI,
            "--source-hdfs-conf-dir",
            conf_str.as_str(),
            "--include",
            "hmig.*",
            "--out",
            plan_str.as_str(),
            "--json",
        ];
        if map {
            args.extend(["--map-prefix", rule.as_str()]);
        }
        self.rdl_code(&args, &[])
    }

    fn run(
        &mut self,
        extra: &[&str],
        env: &[(&str, &str)],
    ) -> Result<(i32, Option<Value>, String)> {
        let plan = self.plan_path();
        let plan_str = plan.to_str().context("plan path")?.to_owned();
        let mut args = vec!["migrate", "run", plan_str.as_str(), "--json"];
        args.extend(extra);
        let (code, stdout, stderr) = self.rdl_code(&args, env)?;
        Ok((code, serde_json::from_str(&stdout).ok(), stderr))
    }

    fn sql_count(&mut self, table: &str) -> Result<i64> {
        let (code, stdout, stderr) = self.rdl_code(
            &[
                "sql",
                "--format",
                "json",
                "-e",
                &format!("SELECT count(*) AS cnt FROM hmig.{table}"),
            ],
            &[("RDL_WAREHOUSE", TARGET_BUCKET), ("RDL_NAMESPACE", "hmig")],
        )?;
        ensure!(code == 0, "rdl sql count {table} failed: {stderr}");
        let rows: Value = serde_json::from_str(&stdout)?;
        rows[0]["cnt"].as_i64().context("count row")
    }

    fn config(&self) -> Result<Config> {
        Ok(Config::from_project(&self.repo)?)
    }

    fn rustfs_client(&self) -> Result<aws_sdk_s3::Client> {
        let config = self.config()?;
        let (access, secret) = config.s3_credentials();
        Ok(s3_client(RUSTFS, access, secret))
    }

    fn get_rustfs(&self, path: &str) -> Result<bytes::Bytes> {
        let client = self.rustfs_client()?;
        let uri = ObjectUri::parse(path).context("path")?;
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

    fn hmig_tables(&self, warehouse: &str) -> Result<Vec<String>> {
        let Some(id) = self.warehouse_id(warehouse)? else {
            return Ok(Vec::new());
        };
        let catalog = Lakekeeper::new(self.config()?);
        Ok(self
            .runtime
            .block_on(catalog.list_tables(&id))?
            .into_iter()
            .filter(|table| table.namespace == "hmig")
            .map(|table| table.name)
            .collect())
    }

    fn target_state(&self) -> Result<(Listing, Vec<String>)> {
        let lake = self.listing(&self.rustfs_client()?, TARGET_BUCKET)?;
        let mut tables = Vec::new();
        if let Some(id) = self.warehouse_id(TARGET_BUCKET)? {
            let catalog = Lakekeeper::new(self.config()?);
            for table in self.runtime.block_on(catalog.list_tables(&id))? {
                tables.push(format!(
                    "{}.{}.{}",
                    TARGET_BUCKET, table.namespace, table.name
                ));
            }
        }
        tables.sort();
        Ok((lake, tables))
    }

    fn load_table(&self, table: &str) -> Result<Value> {
        let config = self.config()?;
        let id = self
            .warehouse_id(TARGET_BUCKET)?
            .context("lake warehouse")?;
        let url = format!(
            "{}catalog/v1/{id}/namespaces/hmig/tables/{table}",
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

    fn source_metadata_hdfs(&self, location: &str) -> Result<Value> {
        let uri = ObjectUri::parse(location).context("hdfs metadata location")?;
        let source = HdfsSource::new(Some(&self.host_conf_dir))?;
        let bytes = self
            .runtime
            .block_on(source.get(&uri.authority, &uri.key))
            .map_err(|error| anyhow::anyhow!("read {location}: {error}"))?;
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

fn write_host_hadoop_conf(dir: &Path, nn1: &str, nn2: &str) -> Result<()> {
    fs::write(
        dir.join("core-site.xml"),
        r#"<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://rdlns</value>
  </property>
  <property>
    <name>ipc.client.connect.timeout</name>
    <value>3000</value>
  </property>
</configuration>
"#,
    )?;
    fs::write(
        dir.join("hdfs-site.xml"),
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property>
    <name>dfs.nameservices</name>
    <value>rdlns</value>
  </property>
  <property>
    <name>dfs.ha.namenodes.rdlns</name>
    <value>nn1,nn2</value>
  </property>
  <property>
    <name>dfs.namenode.rpc-address.rdlns.nn1</name>
    <value>{nn1}</value>
  </property>
  <property>
    <name>dfs.namenode.rpc-address.rdlns.nn2</name>
    <value>{nn2}</value>
  </property>
  <property>
    <name>dfs.client.failover.proxy.provider.rdlns</name>
    <value>org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider</value>
  </property>
</configuration>
"#
        ),
    )?;
    Ok(())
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
        .find(|table| table["database"] == "hmig" && table["table"] == name)
        .with_context(|| format!("hmig.{name} not in plan"))
}

fn report_table<'a>(report: &'a Value, name: &str) -> Result<&'a Value> {
    report["tables"]
        .as_array()
        .context("tables")?
        .iter()
        .find(|table| table["database"] == "hmig" && table["table"] == name)
        .with_context(|| format!("hmig.{name} not in report"))
}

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

fn create_legacy_hive_table() -> Result<()> {
    use hive_metastore::model::{FieldSchema, SerDeInfo, StorageDescriptor, Table};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let client = hive_metastore::Client::builder().uri(HMS_URI).build()?;
        let table = Table::builder("hmig", "legacy_hive")
            .table_type("EXTERNAL_TABLE")
            .parameter("EXTERNAL", "TRUE")
            .sd(StorageDescriptor::builder()
                .columns([
                    FieldSchema::new("id", "bigint"),
                    FieldSchema::new("name", "string"),
                ])
                .location("hdfs://rdlns/warehouse/legacy")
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
CREATE NAMESPACE IF NOT EXISTS hms.hmig LOCATION 'hdfs://rdlns/warehouse/hmig.db';
CREATE TABLE hms.hmig.events (id BIGINT, name STRING) USING iceberg;
INSERT INTO hms.hmig.events VALUES (1, 'a'), (2, 'b');
INSERT INTO hms.hmig.events VALUES (3, 'c');
INSERT INTO hms.hmig.events VALUES (4, 'd'), (5, 'e');
CREATE TABLE hms.hmig.orders_p (id BIGINT, ts TIMESTAMP, amount DOUBLE) USING iceberg PARTITIONED BY (days(ts));
INSERT INTO hms.hmig.orders_p VALUES (1, TIMESTAMP '2026-01-01 10:00:00', 1.5), (2, TIMESTAMP '2026-01-02 11:00:00', 2.5);
ALTER TABLE hms.hmig.orders_p ADD COLUMN note STRING;
INSERT INTO hms.hmig.orders_p VALUES (3, TIMESTAMP '2026-01-02 12:00:00', 3.5, 'x'), (4, TIMESTAMP '2026-01-03 09:00:00', 4.5, 'y');
ALTER TABLE hms.hmig.orders_p CREATE TAG t1;
CREATE TABLE hms.hmig.orders_mor (id BIGINT, status STRING) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read');
INSERT INTO hms.hmig.orders_mor VALUES (1, 'new'), (2, 'new'), (3, 'new'), (4, 'new'), (5, 'new');
DELETE FROM hms.hmig.orders_mor WHERE id = 2;
UPDATE hms.hmig.orders_mor SET status = 'done' WHERE id = 3;
CREATE TABLE hms.hmig.big (id BIGINT, payload STRING) USING iceberg TBLPROPERTIES ('write.target-file-size-bytes'='536870912', 'write.parquet.compression-codec'='uncompressed');
INSERT INTO hms.hmig.big SELECT /*+ COALESCE(1) */ id, concat(sha2(cast(id as string), 256), sha2(cast(id + 100000000 as string), 256)) AS payload FROM range(0, 600000);
CREATE TABLE hms.hmig.outside (id BIGINT) USING iceberg LOCATION 'hdfs://rdlns/other/outside';
INSERT INTO hms.hmig.outside VALUES (1);
";

/// Assertion 6 for one table.
fn check_catalog_view(h: &Harness, plan: &Value, name: &str) -> Result<()> {
    let planned = table(plan, name)?;
    let location = planned["source_metadata_location"]
        .as_str()
        .context("source location")?;
    let source = h.source_metadata_hdfs(location)?;
    let loaded = h.load_table(name)?;
    let target = &loaded["metadata"];
    let metadata_location = loaded["metadata-location"].as_str().context("location")?;
    ensure!(
        metadata_location.starts_with(&format!("{DST}/")) && metadata_location == map(location),
        "{name} metadata-location {metadata_location} != {}",
        map(location)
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
    Ok(())
}

/// Assertion 8 (Iceberg Java reader), matching T31's method.
fn java_counts(h: &Harness, tables: &[&str]) -> Result<BTreeMap<String, i64>> {
    let config = h.config()?;
    let (access, secret) = config.s3_credentials();
    let warehouse = h
        .work
        .path()
        .join(format!("java-wh-{}-{}", tables.join("-"), h.timings.len()));
    let mut sql = String::new();
    for name in tables {
        let loaded = h.load_table(name)?;
        let location = loaded["metadata-location"].as_str().context("location")?;
        let bytes = h.get_rustfs(location)?;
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

fn plan_for(h: &Harness) -> Result<Value> {
    Ok(serde_json::from_slice(&fs::read(h.plan_path())?)?)
}

#[test]
#[ignore = "requires Docker, HDFS test stack and R stack; run on rdl-dev inside /tmp/rdl-docker.lock"]
fn it_migrate_hdfs() -> Result<()> {
    let total = Instant::now();
    let mut h = Harness::new()?;

    // --- Source: HDFS + HMS + Spark ---
    h.step("source: start HDFS test stack", |h| {
        let _ = h.hdfs_compose(&["down", "-v", "--remove-orphans"]);
        h.write_hdfs_env()?;
        h.hdfs_compose_ok(&["up", "-d", "--wait", "--wait-timeout", "600"])?;
        h.hdfs_compose_ok(&[
            "exec",
            "-T",
            "namenode",
            "/opt/hadoop/bin/hdfs",
            "dfs",
            "-mkdir",
            "-p",
            "/warehouse/legacy",
            "/other",
        ])?;
        Ok(())
    })?;
    h.step("source: create tables on HDFS with Spark", |h| {
        h.spark(SETUP_SQL)?;
        create_legacy_hive_table()
    })?;

    let mut spark_counts = BTreeMap::new();
    let mut spark_snapshots = BTreeMap::new();
    h.step("source: record counts, snapshots, and HDFS baseline", |h| {
        for name in ALL_ICEBERG {
            spark_counts.insert(name, h.spark_count(name)?);
            spark_snapshots.insert(name, h.spark_snapshots(name)?);
        }
        println!("    spark counts {spark_counts:?}");
        for (name, snaps) in &spark_snapshots {
            println!("    {name} snapshots {snaps:?}");
        }
        ensure!(
            spark_snapshots["events"].len() == 3,
            "events must have 3 snapshots"
        );
        ensure!(
            spark_counts["orders_mor"] == 4,
            "orders_mor must have 4 rows"
        );
        Ok(())
    })?;

    let hdfs_baseline = h.hdfs_ls_recursive()?;
    println!("    HDFS baseline: {} regular files", hdfs_baseline.len());
    let max_big_file = hdfs_baseline
        .iter()
        .filter(|(path, _)| path.contains("/hmig.db/big/data/") && path.ends_with(".parquet"))
        .map(|(path, (size, _))| (path.clone(), *size))
        .max_by_key(|(_, size)| *size)
        .context("no parquet file found for hmig.big")?;
    println!(
        "    hmig.big largest data file: {} ({} bytes = {:.1} MiB)",
        max_big_file.0,
        max_big_file.1,
        max_big_file.1 as f64 / (1024.0 * 1024.0)
    );
    ensure!(
        max_big_file.1 > BIG_THRESHOLD_BYTES,
        "hmig.big data file {} is {} bytes, must exceed 64 MiB ({BIG_THRESHOLD_BYTES})",
        max_big_file.0,
        max_big_file.1
    );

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

    // 1. Plan without --map-prefix: every Iceberg table is `rewrite-required`; legacy_hive skipped.
    let plan1_stderr = h.step("1 plan without --map-prefix", |h| {
        let conf = h.host_conf_dir.clone();
        let (code, stdout, stderr) = h.plan(&conf, false)?;
        ensure!(code == 0, "plan without --map-prefix exited {code}");
        let plan: Value = serde_json::from_str(&stdout)?;
        for name in ALL_ICEBERG {
            let t = table(&plan, name)?;
            ensure!(
                t["status"] == "blocked" && t["reason"] == "rewrite-required",
                "{name}: {t}"
            );
        }
        let legacy = table(&plan, "legacy_hive")?;
        ensure!(
            legacy["status"] == "skipped-non-iceberg",
            "legacy_hive: {legacy}"
        );
        Ok(stderr)
    })?;

    // 2. Plan with --map-prefix: read-only on target, correct classification.
    let before = h.target_state()?;
    let (plan, plan2_stderr) = h.step("2 plan with --map-prefix", |h| {
        let conf = h.host_conf_dir.clone();
        let (code, stdout, stderr) = h.plan(&conf, true)?;
        ensure!(code == 0, "mapped plan exited {code}");
        let plan: Value = serde_json::from_str(&stdout)?;
        for name in MIGRATED {
            let t = table(&plan, name)?;
            ensure!(
                t["status"] == "ready" && t["action"] == "rewrite",
                "{name}: {t}"
            );
        }
        let outside = table(&plan, "outside")?;
        ensure!(
            outside["status"] == "blocked" && outside["reason"] == "unmapped-path",
            "outside: {outside}"
        );
        let legacy = table(&plan, "legacy_hive")?;
        ensure!(
            legacy["status"] == "skipped-non-iceberg",
            "legacy_hive: {legacy}"
        );
        println!(
            "    summary: {} objects ({} bytes), {} rewrite objects",
            plan["summary"]["objects"],
            plan["summary"]["bytes"],
            plan["summary"]["rewrite_objects"]
        );
        Ok((plan, stderr))
    })?;
    h.step("2 plan is read-only on target", |h| {
        ensure!(
            h.target_state()? == before,
            "plan modified RustFS or Lakekeeper"
        );
        Ok(())
    })?;

    // 3. HA failover log: nn1 failed, switched to nn2, and plan succeeded.
    h.step("3 HA failover recorded in logs", |_h| {
        let combined = format!("{plan1_stderr}\n{plan2_stderr}");
        println!("    HA plan stderr:\n{plan2_stderr}");
        ensure!(
            combined.contains("nn1")
                && combined.contains("nn2")
                && combined.contains("rdlns")
                && (combined.contains("failover") || combined.contains("switched to")),
            "expected HA failover from nn1 to nn2 in logs:\n{combined}"
        );
        Ok(())
    })?;

    // 4. HA negative case: both nn1 and nn2 unreachable -> exit 1 in O(ipc.client.connect.timeout).
    h.step("4 HA negative: both nn1 and nn2 unreachable", |h| {
        let conf = h.broken_conf_dir.clone();
        let started = Instant::now();
        // Use a separate plan output path so we don't overwrite the valid mapped plan.json.
        let broken_plan = h.work.path().join("broken-plan.json");
        let args = [
            "migrate",
            "plan",
            "--hms-uri",
            HMS_URI,
            "--source-hdfs-conf-dir",
            conf.to_str().context("broken conf")?,
            "--include",
            "hmig.*",
            "--map-prefix",
            &format!("{SRC}={DST}"),
            "--out",
            broken_plan.to_str().context("broken plan")?,
            "--json",
        ];
        let (code, _stdout, stderr) = h.rdl_code(&args, &[])?;
        let elapsed = started.elapsed().as_secs_f64();
        println!("    broken HA plan exited {code} in {elapsed:.2}s; stderr: {stderr}");
        ensure!(code == 1, "expected exit code 1, got {code}");
        ensure!(
            elapsed < 10.0,
            "broken HA plan took {elapsed:.2}s (expected O(ipc.client.connect.timeout=3s))"
        );
        ensure!(
            stderr.contains("rdlns"),
            "error should mention nameservice rdlns: {stderr}"
        );
        Ok(())
    })?;

    // 5. Interrupted run + resume (with HDFS throughput measurement).
    let first = plan["tables"]
        .as_array()
        .context("tables")?
        .iter()
        .find(|t| t["status"] == "ready" && t["action"] == "rewrite")
        .context("no rewrite table")?;
    let fail_after = first["verbatim_count"]
        .as_u64()
        .context("verbatim_count")?
        .saturating_add(1);
    h.step("5a interrupted run (RDL_MIGRATE_FAIL_AFTER_OBJECTS)", |h| {
        let n = fail_after.to_string();
        let (code, _, _) = h.run(
            &["--concurrency", "1"],
            &[("RDL_MIGRATE_FAIL_AFTER_OBJECTS", &n)],
        )?;
        ensure!(code == 1, "interrupted run exit code {code}");
        ensure!(
            h.hmig_tables(TARGET_BUCKET)?.is_empty(),
            "tables registered after interruption"
        );
        Ok(())
    })?;

    let (run_bytes_copied, run_secs) = h.step("5b resume run", |h| {
        let started = Instant::now();
        let (code, report, _) = h.run(&[], &[])?;
        let elapsed = started.elapsed().as_secs_f64();
        let report = report.context("run report")?;
        ensure!(code == 2, "resumed run exit code {code}");
        ensure!(
            !report.to_string().contains("target-object-conflict"),
            "conflict on resume: {report}"
        );
        for name in MIGRATED {
            let t = report_table(&report, name)?;
            ensure!(t["status"] == "migrated", "{name}: {t}");
            println!(
                "    {name}: copied {} ({} bytes), rewrote {} ({} bytes), present {}, rewrite {} ms, read-back {} ms",
                t["objects_copied"],
                t["bytes_copied"],
                t["objects_rewritten"],
                t["bytes_rewritten"],
                t["rewritten_present"],
                t["rewrite_ms"],
                t["readback_ms"]
            );
        }
        let copied = report["bytes_copied"].as_u64().unwrap_or(0);
        let mib_per_s = (copied as f64 / (1024.0 * 1024.0)) / elapsed.max(0.001);
        println!(
            "    HDFS copy+upload throughput: {copied} bytes in {elapsed:.2}s ({mib_per_s:.1} MiB/s)"
        );
        Ok((copied, elapsed))
    })?;

    // 6–8: loadTable, validate --level sample, rdl sql + Iceberg Java counts.
    let check_tables =
        |h: &mut Harness, names: &[&str], counts: &BTreeMap<&str, i64>, tag: &str| -> Result<()> {
            h.step(&format!("6 loadTable{tag}"), |h| {
                let p = plan_for(h)?;
                for name in names {
                    check_catalog_view(h, &p, name)?;
                }
                Ok(())
            })?;
            h.step(&format!("7 validate --level sample{tag}"), |h| {
                let plan_str = h.plan_path().to_str().context("plan")?.to_owned();
                let (code, stdout, _) = h.rdl_code(
                    &[
                        "migrate",
                        "validate",
                        plan_str.as_str(),
                        "--level",
                        "sample",
                    ],
                    &[],
                )?;
                println!("{stdout}");
                ensure!(code == 0, "validate exit code {code}");
                Ok(())
            })?;
            h.step(&format!("8a rdl sql counts{tag}"), |h| {
                for name in names {
                    let count = h.sql_count(name)?;
                    println!("    {name}: rdl sql {count}, spark {}", counts[name]);
                    ensure!(count == counts[name], "{name}: {count} != {}", counts[name]);
                }
                Ok(())
            })?;
            h.step(&format!("8b Iceberg Java counts{tag}"), |h| {
                let java = java_counts(h, names)?;
                for name in names {
                    println!("    {name}: Java {}, spark {}", java[*name], counts[name]);
                    ensure!(
                        java[*name] == counts[name],
                        "{name}: Java {} != {}",
                        java[*name],
                        counts[name]
                    );
                }
                Ok(())
            })?;
            Ok(())
        };
    check_tables(&mut h, &MIGRATED, &spark_counts, "")?;

    // 9. Source advances on hmig.events -> stale -> re-plan & resync -> re-check 6–8.
    let events_paths_before = h.spark_table_hdfs_paths("events")?;
    let events_before = h.load_table("events")?["metadata-location"].clone();
    h.step("9a source INSERT -> stale plan", |h| {
        h.spark("INSERT INTO hms.hmig.events VALUES (6, 'f'), (7, 'g')")?;
        let (code, report, _) = h.run(&[], &[])?;
        let report = report.context("stale run report")?;
        ensure!(code == 2, "stale run exit code {code}");
        ensure!(
            report_table(&report, "events")?["status"] == "stale",
            "events not stale: {report}"
        );
        ensure!(
            h.load_table("events")?["metadata-location"] == events_before,
            "stale table changed on target"
        );
        Ok(())
    })?;
    let events_paths_after = h.spark_table_hdfs_paths("events")?;
    let spark_step9_new_files: BTreeSet<String> = events_paths_after
        .difference(&events_paths_before)
        .cloned()
        .collect();
    println!(
        "    Spark step-9 new HDFS files ({}): {:?}",
        spark_step9_new_files.len(),
        spark_step9_new_files
    );
    spark_counts.insert("events", h.spark_count("events")?);

    h.step("9b re-plan and resync events", |h| {
        let conf = h.host_conf_dir.clone();
        let (code, stdout, _) = h.plan(&conf, true)?;
        ensure!(code == 0, "re-plan exited {code}");
        let plan: Value = serde_json::from_str(&stdout)?;
        let ev = table(&plan, "events")?;
        ensure!(ev["status"] == "resync", "events: {ev}");
        let to_rewrite = ev["objects_to_rewrite"]
            .as_u64()
            .context("objects_to_rewrite")?;
        let rewrite_count = ev["rewrite_count"].as_u64().context("rewrite_count")?;
        println!("    events resync: {to_rewrite} of {rewrite_count} rewrite objects are new");
        ensure!(
            to_rewrite > 0 && to_rewrite < rewrite_count,
            "resync should rewrite only new metadata files"
        );
        let (code, report, _) = h.run(&[], &[])?;
        let report = report.context("resync run report")?;
        ensure!(code == 2, "resync run exit code {code}");
        let run = report_table(&report, "events")?;
        ensure!(run["status"] == "resynced", "events: {run}");
        ensure!(
            run["objects_rewritten"].as_u64() == Some(to_rewrite)
                && run["rewritten_present"].as_u64() == Some(rewrite_count - to_rewrite),
            "events rewrote other than the new files: {run}"
        );
        Ok(())
    })?;
    check_tables(&mut h, &["events"], &spark_counts, " (events after resync)")?;

    // 10. Source HDFS strictly read-only: compare `hdfs dfs -ls -R /` with baseline,
    // excluding ONLY the exact files Spark wrote in step 9.
    h.step("10 source HDFS unchanged (read-only verification)", |h| {
        let after = h.hdfs_ls_recursive()?;
        for (path, before_meta) in &hdfs_baseline {
            let after_meta = after
                .get(path)
                .with_context(|| format!("baseline HDFS file disappeared: {path}"))?;
            ensure!(
                after_meta == before_meta,
                "baseline HDFS file modified: {path}: before {before_meta:?} != after {after_meta:?}"
            );
        }
        let mut unexpected = Vec::new();
        for path in after.keys() {
            if !hdfs_baseline.contains_key(path) && !spark_step9_new_files.contains(path) {
                unexpected.push(path.clone());
            }
        }
        ensure!(
            unexpected.is_empty(),
            "unexpected new files on source HDFS (not in Spark step-9 write record): {unexpected:?}"
        );
        println!(
            "    HDFS read-only verified: {} baseline files identical, {} expected Spark step-9 files, 0 unexpected",
            hdfs_baseline.len(),
            spark_step9_new_files.len()
        );
        Ok(())
    })?;

    // 11. No RustFS credentials or HADOOP_TOKEN_FILE_LOCATION contents in logs or plan/journal/validation files.
    h.step("11 no secrets leaked in logs or artifacts", |h| {
        let config = h.config()?;
        let (rustfs_access, rustfs_secret) = config.s3_credentials();
        let secrets = [
            ("RUSTFS_ACCESS_KEY", rustfs_access),
            ("RUSTFS_SECRET_KEY", rustfs_secret),
            ("HADOOP_TOKEN_FILE_LOCATION content", TOKEN_SENTINEL),
        ];
        for (idx, log) in h.captured_logs.iter().enumerate() {
            for (label, secret) in &secrets {
                ensure!(!log.contains(secret), "captured log #{idx} leaked {label}");
            }
        }
        for path in [
            h.plan_path(),
            rdl_migrate::run::journal_path(&h.plan_path()),
            rdl_migrate::validate::validation_path(&h.plan_path()),
        ] {
            if path.exists() {
                let text = fs::read_to_string(&path)?;
                for (label, secret) in &secrets {
                    ensure!(
                        !text.contains(secret),
                        "file {} leaked {label}",
                        path.display()
                    );
                }
            }
        }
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
    println!(
        "  resume run throughput: {run_bytes_copied} bytes in {run_secs:.2}s ({:.1} MiB/s)",
        (run_bytes_copied as f64 / (1024.0 * 1024.0)) / run_secs.max(0.001)
    );
    println!("  rewriting {rewrite_ms} ms, of which read-back checks {readback_ms} ms");
    println!("  total {:.1}s", total.elapsed().as_secs_f64());
    Ok(())
}
