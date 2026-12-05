use std::{
    fs::OpenOptions,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use iceberg::{
    Catalog, NamespaceIdent, TableCreation,
    spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type},
    transaction::{ApplyTransactionAction, Transaction},
    writer::{
        IcebergWriter, IcebergWriterBuilder,
        base_writer::data_file_writer::DataFileWriterBuilder,
        file_writer::{
            ParquetWriterBuilder,
            location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
            rolling_writer::RollingFileWriterBuilder,
        },
    },
};
use rdl_sql::{
    arrow::{array::Int64Array, record_batch::RecordBatch},
    parquet::file::properties::WriterProperties,
};
use tempfile::TempDir;

const LOCK: &str = include_str!("../../../versions.lock");

#[tokio::test]
#[ignore = "requires Docker Compose and OpenSSL"]
async fn it_sql() -> Result<()> {
    let stack = Stack::new()?;
    stack.compose(&["up", "-d", "--wait", "--wait-timeout", "120"])?;
    let init = stack.rdl(&["init"]).output()?;
    ensure!(
        init.status.success(),
        "rdl init failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );

    let fixture = stack.fixture_process()?;
    ensure!(
        fixture.status.success(),
        "Iceberg fixture failed: {}",
        String::from_utf8_lossy(&fixture.stderr)
    );

    let table = stack.query(&["-e", "select count(*) from demo.t"])?;
    ensure!(
        table
            .lines()
            .any(|line| line.split('|').any(|cell| cell.trim() == "3")),
        "expected count 3: {table}"
    );
    println!("rdl sql -e count from demo.t:\n{table}");

    let csv = stack.query(&["-e", "select count(*) as n from t", "--format", "csv"])?;
    assert_eq!(csv, "n\n3\n");
    let json = stack.query(&[
        "-e",
        "select id from lake.demo.t order by id",
        "--format",
        "json",
        "--timing",
    ])?;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json)?,
        serde_json::json!([
            { "id": 1 }, { "id": 2 }, { "id": 3 },
        ])
    );

    #[cfg(unix)]
    stack.check_terminal().await?;
    stack.compose(&["down", "-v"])?;
    stack.cleaned.set(true);
    Ok(())
}

#[tokio::test]
#[ignore = "fixture subprocess invoked by it_sql"]
async fn seed_fixture() -> Result<()> {
    if std::env::var_os("RDL_T06_FIXTURE").is_none() {
        return Ok(());
    }
    let config = rdl_common::Config::from_env()?;
    let catalog = rdl_sql::connect_catalog(&config).await?;
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()?;
    let table = catalog
        .create_table(
            &NamespaceIdent::new(config.namespace),
            TableCreation::builder()
                .name("t".into())
                .schema(schema)
                .build(),
        )
        .await?;

    let schema = Arc::new(table.metadata().current_schema().as_ref().try_into()?);
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))])?;
    let parquet = ParquetWriterBuilder::new(
        WriterProperties::default(),
        table.metadata().current_schema().clone(),
    );
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new("t06".into(), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
    writer.write(batch).await?;
    let files = writer.close().await?;
    let transaction = Transaction::new(&table);
    transaction
        .fast_append()
        .add_data_files(files)
        .apply(transaction)?
        .commit(&catalog)
        .await?;
    Ok(())
}

struct Stack {
    repo: PathBuf,
    directory: TempDir,
    project: String,
    cleaned: std::cell::Cell<bool>,
}

impl Stack {
    fn new() -> Result<Self> {
        let random = Command::new("openssl")
            .args(["rand", "-hex", "86"])
            .output()?;
        ensure!(random.status.success(), "openssl rand failed");
        let random = std::str::from_utf8(&random.stdout)?.trim();
        ensure!(
            random.len() == 172 && random.bytes().all(|c| c.is_ascii_hexdigit()),
            "invalid openssl output"
        );
        let stack = Self {
            repo: Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."),
            directory: tempfile::tempdir()?,
            project: format!("rdl-t06-{}", &random[..16]),
            cleaned: std::cell::Cell::new(true),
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
        writeln!(env, "POSTGRES_USER=rdl_sql")?;
        writeln!(env, "POSTGRES_PASSWORD={}", &random[16..64])?;
        writeln!(env, "LAKEKEEPER__PG_ENCRYPTION_KEY={}", &random[64..112])?;
        writeln!(env, "RUSTFS_ACCESS_KEY={}", &random[112..132])?;
        writeln!(env, "RUSTFS_SECRET_KEY={}", &random[132..172])?;
        Ok(stack)
    }

    fn env_path(&self) -> PathBuf {
        self.directory.path().join(".env")
    }

    fn compose(&self, args: &[&str]) -> Result<()> {
        if args.first() == Some(&"up") {
            self.cleaned.set(false);
        }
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
        let output = command.output()?;
        ensure!(
            output.status.success(),
            "docker compose {args:?} failed with {}",
            output.status
        );
        Ok(())
    }

    fn configure(&self, command: &mut Command) {
        command
            .current_dir(&self.repo)
            .env("RDL_ENV_FILE", self.env_path());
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
    }

    fn rdl(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rdl"));
        self.configure(&mut command);
        command.args(args);
        command
    }

    fn fixture_process(&self) -> Result<Output> {
        let mut command = Command::new(std::env::current_exe()?);
        self.configure(&mut command);
        Ok(command
            .env("RDL_T06_FIXTURE", "1")
            .args(["--exact", "seed_fixture", "--ignored", "--nocapture"])
            .output()?)
    }

    fn query(&self, args: &[&str]) -> Result<String> {
        let output = self
            .rdl(&["sql"])
            .args(args)
            // Reading actual data must use Lakekeeper's vended credentials.
            .env("RUSTFS_ACCESS_KEY", "<invalid-local-access>")
            .env("RUSTFS_SECRET_KEY", "<invalid-local-secret>")
            .output()?;
        let stderr = String::from_utf8(output.stderr)?;
        ensure!(output.status.success(), "rdl sql failed: {stderr}");
        if args.contains(&"--timing") {
            ensure!(
                stderr.contains("Planning:") && stderr.contains("execution:"),
                "missing query timings"
            );
            println!("{stderr}");
        }
        Ok(String::from_utf8(output.stdout)?.replace("\r\n", "\n"))
    }

    #[cfg(unix)]
    async fn check_terminal(&self) -> Result<()> {
        use std::{process::Stdio, time::Duration};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut command = Command::new("script");
        self.configure(&mut command);
        command
            .args(["-q", "-e", "-c", "exec \"$RDL_TEST_BIN\" sql", "/dev/null"])
            .env("RDL_TEST_BIN", env!("CARGO_BIN_EXE_rdl"))
            .env("XDG_DATA_HOME", self.directory.path())
            .env("TERM", "xterm")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        let mut child = tokio::process::Command::from(command)
            .kill_on_drop(true)
            .spawn()?;
        let mut input = child.stdin.take().context("open PTY input")?;
        let mut output = child.stdout.take().context("open PTY output")?;
        let transcript = tokio::time::timeout(Duration::from_secs(30), async {
            let mut transcript = Vec::new();
            for line in ["\\d\n", "\\d t\n", "select count(*)\nfrom t;\n", "\\q\n"] {
                let start = transcript.len();
                while !transcript[start..].windows(5).any(|buf| buf == b"rdl> ") {
                    let mut buf = [0; 1024];
                    let count = output.read(&mut buf).await?;
                    ensure!(
                        count > 0,
                        "REPL exited before the prompt: {}",
                        String::from_utf8_lossy(&transcript)
                    );
                    transcript.extend_from_slice(&buf[..count]);
                }
                input.write_all(line.as_bytes()).await?;
            }
            drop(input);
            output.read_to_end(&mut transcript).await?;
            ensure!(child.wait().await?.success(), "interactive rdl sql failed");
            Ok::<_, anyhow::Error>(String::from_utf8(transcript)?)
        })
        .await
        .context("timed out driving the real SQL terminal")??;
        ensure!(
            transcript.contains("table_name")
                && transcript
                    .lines()
                    .any(|line| line.split('|').any(|cell| cell.trim() == "t")),
            "\\d did not list table t: {transcript}"
        );
        ensure!(
            transcript.contains("column_name") && transcript.contains("Int64"),
            "\\d t did not describe id"
        );
        ensure!(
            transcript
                .lines()
                .any(|line| line.split('|').any(|cell| cell.trim() == "3")),
            "multi-line count did not return 3"
        );
        ensure!(
            self.directory
                .path()
                .join("rustdatalake/sql.history")
                .is_file(),
            "SQL history was not saved"
        );
        println!(
            "PTY: \\d listed t, \\d t described id, multi-line count returned 3, \\q saved history"
        );
        Ok(())
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        if !self.cleaned.get()
            && let Err(error) = self.compose(&["down", "-v"])
        {
            eprintln!("cleanup failed for {}: {error}", self.project);
        }
    }
}
