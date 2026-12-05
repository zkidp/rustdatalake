use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use reqwest::blocking::Client;
use serde_json::{Value, json};

const LOCK: &str = include_str!("../../../versions.lock");
const CATALOG: &str = "http://127.0.0.1:8181";

#[test]
#[ignore = "requires Docker Compose and OpenSSL"]
fn it_init() -> Result<()> {
    let mut stack = Stack::new()?;
    let verification: Result<()> = (|| {
        stack.up()?;
        for run in 1..=3 {
            let output = stack.init()?;
            ensure!(
                output.status.success(),
                "rdl init run {run} failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = std::str::from_utf8(&output.stdout)?;
            println!("rdl init run {run}:\n{stdout}");
            let lines: Vec<_> = stdout.lines().collect();
            ensure!(lines.len() == 4, "run {run}: expected four init steps");
            let expected = if run == 1 {
                ["Created", "Created", "Created", "Created"]
            } else {
                [
                    "AlreadyExists",
                    "AlreadyExists",
                    "Verified",
                    "AlreadyExists",
                ]
            };
            for (line, outcome) in lines.iter().zip(expected) {
                ensure!(
                    line.ends_with(outcome),
                    "run {run}: expected {outcome}, got {line}"
                );
            }
        }

        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        let warehouses: Value = client
            .get(format!("{CATALOG}/management/v1/warehouse"))
            .send()?
            .error_for_status()?
            .json()?;
        let warehouse = &warehouses["warehouses"][0];
        ensure!(warehouse["name"] == "lake", "lake warehouse missing");
        let id = warehouse["warehouse-id"]
            .as_str()
            .context("missing warehouse-id")?;
        let namespace_url = format!("{CATALOG}/catalog/v1/{id}/namespaces/demo");
        let namespace: Value = client
            .get(&namespace_url)
            .send()?
            .error_for_status()?
            .json()?;
        ensure!(
            namespace["namespace"] == json!(["demo"]),
            "demo namespace missing"
        );
        println!("REST confirmed warehouse lake and namespace demo");

        let table: Value = client
            .post(format!("{namespace_url}/tables"))
            .header("X-Iceberg-Access-Delegation", "vended-credentials")
            .json(&json!({
                "name": "sts_probe",
                "schema": {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{ "id": 1, "name": "id", "type": "long", "required": true }],
                }
            }))
            .send()?
            .error_for_status()?
            .json()?;
        let token_present = |config: &Value| {
            config["s3.session-token"]
                .as_str()
                .is_some_and(|token| !token.is_empty())
        };
        ensure!(
            token_present(&table["config"])
                || table["storage-credentials"]
                    .as_array()
                    .is_some_and(|entries| {
                        entries.iter().any(|entry| token_present(&entry["config"]))
                    }),
            "Lakekeeper did not vend an S3 session token"
        );
        println!("Lakekeeper returned an STS session token");

        let warehouse_url = format!("{CATALOG}/management/v1/warehouse/{id}");
        let details: Value = client
            .get(&warehouse_url)
            .send()?
            .error_for_status()?
            .json()?;
        let endpoint = format!("http://{}-rustfs-1:9000", stack.project);
        let mut altered = details["storage-profile"].clone();
        altered["endpoint"] = json!(endpoint);
        client
            .post(format!("{warehouse_url}/storage"))
            .json(&json!({
                "storage-profile": altered,
                "storage-credential": {
                    "type": "s3",
                    "credential-type": "access-key",
                    "aws-access-key-id": stack.access,
                    "aws-secret-access-key": stack.secret,
                },
            }))
            .send()?
            .error_for_status()?;
        let output = stack.init()?;
        let stderr = String::from_utf8(output.stderr)?;
        ensure!(
            output.status.code() == Some(1),
            "endpoint drift must cause exit code 1"
        );
        ensure!(
            stderr.contains("✗ 创建仓库：warehouse configuration differs in: endpoint"),
            "endpoint drift was not reported: {stderr}"
        );
        let details: Value = client
            .get(&warehouse_url)
            .send()?
            .error_for_status()?
            .json()?;
        ensure!(
            details["storage-profile"]["endpoint"]
                .as_str()
                .map(|value| value.trim_end_matches('/'))
                == Some(endpoint.as_str()),
            "rdl init overwrote the warehouse endpoint"
        );
        println!(
            "Changed warehouse endpoint via REST. rdl init reported endpoint drift and preserved the change."
        );
        Ok(())
    })();
    let teardown = stack.down();
    verification?;
    teardown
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
        let project = format!("rdl-init-{}", &random[..16]);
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
        writeln!(env, "POSTGRES_USER=rdl_init")?;
        writeln!(env, "POSTGRES_PASSWORD={}", &random[16..64])?;
        writeln!(env, "LAKEKEEPER__PG_ENCRYPTION_KEY={}", &random[64..112])?;
        writeln!(env, "RUSTFS_ACCESS_KEY={}", stack.access)?;
        writeln!(env, "RUSTFS_SECRET_KEY={}", stack.secret)?;
        Ok(stack)
    }

    fn env_path(&self) -> PathBuf {
        self.directory.join(".env")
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

    fn init(&self) -> Result<Output> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rdl"));
        command
            .current_dir(&self.repo)
            .env("RDL_ENV_FILE", self.env_path())
            .arg("init");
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
        command.output().context("run rdl init")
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
