use std::{
    env, fs,
    net::SocketAddr,
    path::Path,
    process::{Command, Output},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, StatusCode, body::Incoming, server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use iceberg::io::{FileIOBuilder, GCS_NO_AUTH, GCS_SERVICE_HOST};
use rdl_catalog::RestStorageFactory;
use rdl_common::VersionsLock;
use tokio::net::TcpListener;

const ENV_KEYS_TO_CLEAR: &[&str] = &[
    "RDL_ENV_FILE",
    "RDL_CATALOG_KIND",
    "RDL_CATALOG_URI",
    "RDL_CATALOG_AUTH",
    "RDL_CATALOG_TOKEN",
    "RDL_CATALOG_CREDENTIAL",
    "RDL_CATALOG_OAUTH2_URI",
    "RDL_CATALOG_SCOPE",
    "RDL_CATALOG_ACCESS_DELEGATION",
    "RDL_CATALOG_HEADER_POLARIS_REALM",
    "RDL_CATALOG_HEADER_X_TENANT_ID",
    "RUSTFS_ACCESS_KEY",
    "RUSTFS_SECRET_KEY",
    "RDL_S3_ENDPOINT",
    "RDL_LAKEKEEPER_URL",
    "RDL_WAREHOUSE_S3_ENDPOINT",
    "RDL_WAREHOUSE",
    "RDL_NAMESPACE",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_ENDPOINT_URL",
    "AWS_PROFILE",
];

fn rdl_cmd(
    cwd: &Path,
    project_dir: Option<&Path>,
    envs: &[(&str, &str)],
    args: &[&str],
) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rdl"));
    cmd.current_dir(cwd);
    if let Some(dir) = project_dir {
        cmd.arg("--project-dir").arg(dir);
    }
    cmd.args(args);
    for key in ENV_KEYS_TO_CLEAR {
        cmd.env_remove(key);
    }
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd
}

fn run_rdl(
    cwd: &Path,
    project_dir: Option<&Path>,
    envs: &[(&str, &str)],
    args: &[&str],
) -> Result<Output> {
    let output = rdl_cmd(cwd, project_dir, envs, args)
        .output()
        .with_context(|| format!("execute rdl {args:?}"))?;
    ensure!(
        output.status.success(),
        "rdl {args:?} failed ({}):\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output)
}

#[test]
fn rest_mode_rejects_local_only_commands() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    fs::create_dir_all(root.join("deploy"))?;
    fs::copy(
        repo.join("deploy/compose.yaml"),
        root.join("deploy/compose.yaml"),
    )?;
    fs::copy(repo.join("versions.lock"), root.join("versions.lock"))?;

    let envs = [("RDL_CATALOG_KIND", "rest")];
    for args in [
        &["up"][..],
        &["down", "--yes"][..],
        &["init"][..],
        &["compact", "demo.orders_rw"][..],
    ] {
        let output = rdl_cmd(root, Some(root), &envs, args).output()?;
        ensure!(
            !output.status.success(),
            "rdl {args:?} should fail in rest mode"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        ensure!(
            stderr.contains("该命令只用于本地栈"),
            "unexpected stderr for rdl {args:?}: {stderr}"
        );
        ensure!(
            !root.join("deploy/.env").exists(),
            "rdl {args:?} must not create deploy/.env in rest mode"
        );
    }
    Ok(())
}

#[derive(Default)]
struct ObservedHeaders {
    auth: Option<String>,
    tenant: Option<String>,
    delegation: Option<String>,
}

async fn start_mock_rest_catalog() -> Result<(SocketAddr, Arc<Mutex<ObservedHeaders>>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let observed = Arc::new(Mutex::new(ObservedHeaders::default()));
    let observed_srv = observed.clone();

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let observed = observed_srv.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let service = service_fn(move |req: Request<Incoming>| {
                    let observed = observed.clone();
                    async move { handle_mock_request(req, observed).await }
                });
                let _ = http1::Builder::new().serve_connection(io, service).await;
            });
        }
    });

    Ok((addr, observed))
}

async fn handle_mock_request(
    req: Request<Incoming>,
    observed: Arc<Mutex<ObservedHeaders>>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let headers = req.headers().clone();
    let body_bytes = req.into_body().collect().await?.to_bytes();
    let body_text = String::from_utf8_lossy(&body_bytes);

    let json_resp = |status: StatusCode, body: &str| {
        Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(body.to_owned())))
            .expect("valid mock response")
    };

    if method == hyper::Method::POST && path == "/v1/oauth/tokens" {
        if body_text.contains("client_secret=good-secret-12345") {
            return Ok(json_resp(
                StatusCode::OK,
                r#"{"access_token":"mock-oauth-tok","token_type":"bearer","issued_token_type":"urn:ietf:params:oauth:token-type:access_token","expires_in":3600}"#,
            ));
        }
        return Ok(json_resp(
            StatusCode::UNAUTHORIZED,
            r#"{"error":{"message":"invalid client credentials","type":"NotAuthorizedException","code":401}}"#,
        ));
    }

    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    if path == "/v1/config" {
        let mut guard = observed.lock().expect("lock observed");
        guard.auth = auth.clone();
        guard.tenant = headers
            .get("x-tenant-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        guard.delegation = headers
            .get("x-iceberg-access-delegation")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
    }

    let authorized = matches!(
        auth.as_deref(),
        Some("Bearer pat-secret-99999" | "Bearer mock-oauth-tok")
    );
    if !authorized {
        return Ok(json_resp(
            StatusCode::UNAUTHORIZED,
            r#"{"error":{"message":"unauthorized","type":"NotAuthorizedException","code":401}}"#,
        ));
    }

    match (method.as_str(), path.as_str()) {
        ("GET", "/v1/config") => Ok(json_resp(
            StatusCode::OK,
            r#"{"defaults":{},"overrides":{"prefix":"wh1"}}"#,
        )),
        ("GET", "/v1/wh1/namespaces") => {
            Ok(json_resp(StatusCode::OK, r#"{"namespaces":[["demo"]]}"#))
        }
        ("HEAD", "/v1/wh1/namespaces/demo") => Ok(Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(Full::new(Bytes::new()))
            .expect("valid 204 response")),
        ("GET", "/v1/wh1/namespaces/demo") => Ok(json_resp(
            StatusCode::OK,
            r#"{"namespace":["demo"],"properties":{}}"#,
        )),
        ("GET", "/v1/wh1/namespaces/demo/tables") => Ok(json_resp(
            StatusCode::OK,
            r#"{"identifiers":[{"namespace":["demo"],"name":"t1"}]}"#,
        )),
        _ => Ok(json_resp(
            StatusCode::NOT_FOUND,
            r#"{"error":{"message":"not found","type":"NoSuchNamespaceException","code":404}}"#,
        )),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_mode_status_and_auth_redaction_via_mock_server() -> Result<()> {
    let (addr, observed) = start_mock_rest_catalog().await?;
    let uri = format!("http://{addr}");
    // Intentionally run in an empty directory without deploy/compose.yaml.
    let empty_dir = tempfile::tempdir()?;

    // 1. Token auth + custom header + access delegation none.
    let token_envs = [
        ("RDL_CATALOG_KIND", "rest"),
        ("RDL_CATALOG_URI", uri.as_str()),
        ("RDL_WAREHOUSE", "wh1"),
        ("RDL_NAMESPACE", "demo"),
        ("RDL_CATALOG_AUTH", "token"),
        ("RDL_CATALOG_TOKEN", "pat-secret-99999"),
        ("RDL_CATALOG_HEADER_X_TENANT_ID", "tenant-secret-alpha"),
        ("RDL_CATALOG_ACCESS_DELEGATION", "none"),
    ];
    let out = run_rdl(empty_dir.path(), None, &token_envs, &["status"])?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    ensure!(stdout.contains("Warehouse wh1: exists"), "{stdout}");
    ensure!(stdout.contains("wh1.demo tables: 1"), "{stdout}");
    ensure!(stdout.contains("Auth\ttoken"), "{stdout}");
    ensure!(stdout.contains("Access delegation\tnone"), "{stdout}");
    ensure!(!stdout.contains("pat-secret-99999") && !stderr.contains("pat-secret-99999"));
    ensure!(!stdout.contains("tenant-secret-alpha") && !stderr.contains("tenant-secret-alpha"));
    {
        let obs = observed.lock().expect("lock observed");
        assert_eq!(obs.auth.as_deref(), Some("Bearer pat-secret-99999"));
        assert_eq!(obs.tenant.as_deref(), Some("tenant-secret-alpha"));
        assert_eq!(obs.delegation, None);
    }

    // 2. OAuth2 wrong secret -> clear auth failure with zero secret leakage.
    let bad_oauth_envs = [
        ("RDL_CATALOG_KIND", "rest"),
        ("RDL_CATALOG_URI", uri.as_str()),
        ("RDL_WAREHOUSE", "wh1"),
        ("RDL_NAMESPACE", "demo"),
        ("RDL_CATALOG_AUTH", "oauth2"),
        ("RDL_CATALOG_CREDENTIAL", "myclient:wrong-secret-67890"),
    ];
    for args in [&["status"][..], &["sql", "-e", "SELECT 1"][..]] {
        let out = rdl_cmd(empty_dir.path(), None, &bad_oauth_envs, args).output()?;
        ensure!(!out.status.success(), "expected failure for rdl {args:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        ensure!(
            !stdout.contains("wrong-secret-67890") && !stderr.contains("wrong-secret-67890"),
            "secret leaked in output:\nstdout={stdout}\nstderr={stderr}"
        );
        ensure!(
            stderr.to_ascii_lowercase().contains("401")
                || stderr.to_ascii_lowercase().contains("authorized")
                || stderr
                    .to_ascii_lowercase()
                    .contains("invalid client credentials"),
            "expected clear auth error, got:\n{stderr}"
        );
    }

    // 3. OAuth2 valid secret + custom scope -> status succeeds and sends vended-credentials header.
    let good_oauth_envs = [
        ("RDL_CATALOG_KIND", "rest"),
        ("RDL_CATALOG_URI", uri.as_str()),
        ("RDL_WAREHOUSE", "wh1"),
        ("RDL_NAMESPACE", "demo"),
        ("RDL_CATALOG_AUTH", "oauth2"),
        ("RDL_CATALOG_CREDENTIAL", "myclient:good-secret-12345"),
        ("RDL_CATALOG_SCOPE", "PRINCIPAL_ROLE:ALL"),
    ];
    let out = run_rdl(empty_dir.path(), None, &good_oauth_envs, &["status"])?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    ensure!(stdout.contains("Warehouse wh1: exists"), "{stdout}");
    ensure!(stdout.contains("wh1.demo tables: 1"), "{stdout}");
    ensure!(
        !stdout.contains("good-secret-12345") && !stderr.contains("good-secret-12345"),
        "oauth secret leaked"
    );
    {
        let obs = observed.lock().expect("lock observed");
        assert_eq!(obs.auth.as_deref(), Some("Bearer mock-oauth-tok"));
        assert_eq!(obs.delegation.as_deref(), Some("vended-credentials"));
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Docker integration tests (run on rdl-dev / rdl-dev2 under /tmp/rdl-docker.lock)
// ---------------------------------------------------------------------------

async fn wait_http_ok(url: &str, timeout: Duration) -> Result<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()?;
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(resp) = client.get(url).send().await
            && resp.status().is_success()
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for {url}");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn create_s3_bucket(endpoint: &str, access: &str, secret: &str, bucket: &str) -> Result<()> {
    let conf = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .region(Region::new("us-east-1"))
        .force_path_style(true)
        .credentials_provider(Credentials::new(access, secret, None, None, "t39-test"))
        .build();
    let s3 = aws_sdk_s3::Client::from_conf(conf);
    match s3.create_bucket().bucket(bucket).send().await {
        Ok(_) => Ok(()),
        Err(err) => {
            let text = format!("{err:?}");
            if text.contains("BucketAlreadyOwnedByYou") || text.contains("BucketAlreadyExists") {
                Ok(())
            } else {
                Err(anyhow::anyhow!("create bucket {bucket} failed: {err}"))
            }
        }
    }
}

struct PolarisCatalogSetup<'a> {
    polaris_base: &'a str,
    realm: &'a str,
    client_id: &'a str,
    client_secret: &'a str,
    catalog_name: &'a str,
    bucket: &'a str,
    external_s3_endpoint: &'a str,
    internal_s3_endpoint: &'a str,
}

async fn setup_polaris_catalog(cfg: &PolarisCatalogSetup<'_>) -> Result<bool> {
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()?;

    let form_body = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("grant_type", "client_credentials")
        .append_pair("client_id", cfg.client_id)
        .append_pair("client_secret", cfg.client_secret)
        .append_pair("scope", "PRINCIPAL_ROLE:ALL")
        .finish();
    let token_resp = http
        .post(format!("{}/api/catalog/v1/oauth/tokens", cfg.polaris_base))
        .header("Polaris-Realm", cfg.realm)
        .header("content-type", "application/x-www-form-urlencoded")
        .body(form_body)
        .send()
        .await
        .context("request Polaris OAuth2 token")?;
    ensure!(
        token_resp.status().is_success(),
        "Polaris OAuth2 token request failed: HTTP {} {}",
        token_resp.status(),
        token_resp.text().await.unwrap_or_default()
    );
    let token_json: serde_json::Value = token_resp.json().await?;
    let token = token_json["access_token"]
        .as_str()
        .context("missing access_token in Polaris response")?;

    // Polaris 1.9.1 STS credential vending sends an inline IAM session policy containing
    // `arn:aws:kms:<region>:<account>:key/*`, which RustFS 1.0.7's STS parser rejects with
    // HTTP 400 (`invalid resource, type: 'unknown'`). Configure `stsUnavailable: true` and
    // test Polaris with `RDL_CATALOG_ACCESS_DELEGATION=none` + standard `AWS_*` env credentials
    // (vended credentials in `rest` mode are verified end-to-end against Lakekeeper in Part 2).
    let create_payload = serde_json::json!({
        "catalog": {
            "name": cfg.catalog_name,
            "type": "INTERNAL",
            "readOnly": false,
            "properties": {
                "default-base-location": format!("s3://{}", cfg.bucket)
            },
            "storageConfigInfo": {
                "storageType": "S3",
                "allowedLocations": [format!("s3://{}", cfg.bucket)],
                "region": "us-east-1",
                "endpoint": cfg.external_s3_endpoint,
                "endpointInternal": cfg.internal_s3_endpoint,
                "pathStyleAccess": true,
                "stsUnavailable": true
            }
        }
    });
    let resp = http
        .post(format!("{}/api/management/v1/catalogs", cfg.polaris_base))
        .bearer_auth(token)
        .header("Polaris-Realm", cfg.realm)
        .json(&create_payload)
        .send()
        .await
        .context("create Polaris catalog")?;
    ensure!(
        resp.status().is_success() || resp.status() == reqwest::StatusCode::CONFLICT,
        "create Polaris catalog failed: HTTP {} {}",
        resp.status(),
        resp.text().await.unwrap_or_default()
    );

    // Grant CATALOG_MANAGE_CONTENT to catalog_admin so root (PRINCIPAL_ROLE:ALL) can read/write tables.
    let grant_resp = http
        .put(format!(
            "{}/api/management/v1/catalogs/{}/catalog-roles/catalog_admin/grants",
            cfg.polaris_base, cfg.catalog_name
        ))
        .bearer_auth(token)
        .header("Polaris-Realm", cfg.realm)
        .json(&serde_json::json!({
            "type": "catalog",
            "privilege": "CATALOG_MANAGE_CONTENT"
        }))
        .send()
        .await
        .context("grant CATALOG_MANAGE_CONTENT on Polaris catalog")?;
    ensure!(
        grant_resp.status().is_success(),
        "grant CATALOG_MANAGE_CONTENT failed: HTTP {} {}",
        grant_resp.status(),
        grant_resp.text().await.unwrap_or_default()
    );

    // Assign catalog_admin to service_admin principal role.
    let assign_resp = http
        .put(format!(
            "{}/api/management/v1/principal-roles/service_admin/catalog-roles/{}",
            cfg.polaris_base, cfg.catalog_name
        ))
        .bearer_auth(token)
        .header("Polaris-Realm", cfg.realm)
        .json(&serde_json::json!({
            "name": "catalog_admin"
        }))
        .send()
        .await
        .context("assign catalog_admin to service_admin")?;
    ensure!(
        assign_resp.status().is_success() || assign_resp.status() == reqwest::StatusCode::CONFLICT,
        "assign catalog_admin failed: HTTP {} {}",
        assign_resp.status(),
        assign_resp.text().await.unwrap_or_default()
    );

    // stsUnavailable=true -> client uses RDL_CATALOG_ACCESS_DELEGATION=none + standard AWS_* env.
    Ok(false)
}

fn query_json(
    cwd: &Path,
    project_dir: Option<&Path>,
    envs: &[(&str, &str)],
    sql: &str,
) -> Result<serde_json::Value> {
    let out = run_rdl(
        cwd,
        project_dir,
        envs,
        &["sql", "--format", "json", "-e", sql],
    )?;
    let stdout = String::from_utf8(out.stdout)?;
    serde_json::from_str(stdout.trim())
        .with_context(|| format!("parse JSON output for query `{sql}`: {stdout}"))
}

fn docker_compose_polaris(
    repo: &Path,
    project_name: &str,
    envs: &[(&str, &str)],
    args: &[&str],
) -> Result<Output> {
    let mut cmd = Command::new("docker");
    cmd.current_dir(repo)
        .args([
            "compose",
            "-p",
            project_name,
            "-f",
            "deploy/compose.polaris.yaml",
        ])
        .args(args);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.output().context("run docker compose for Polaris")
}

#[tokio::test]
#[ignore = "requires Docker Compose; run on rdl-dev/rdl-dev2 under /tmp/rdl-docker.lock"]
async fn it_catalog_rest() -> Result<()> {
    let started = Instant::now();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let versions = VersionsLock::read(&repo)?;
    let rustfs_image = versions.image("rustfs")?.to_owned();
    let polaris_image = versions.image("polaris")?.to_owned();
    let fake_gcs_image = versions.image("fake_gcs_server")?.to_owned();

    let creds = rdl_common::generate_credentials()?;
    let polaris_secret = creds["POSTGRES_PASSWORD"].clone();
    let polaris_s3_access = creds["RUSTFS_ACCESS_KEY"].clone();
    let polaris_s3_secret = creds["RUSTFS_SECRET_KEY"].clone();
    let polaris_project = format!("rdl-polaris-{}", polaris_s3_access[..8].to_lowercase());

    let compose_envs = [
        ("RUSTFS_IMAGE", rustfs_image.as_str()),
        ("POLARIS_IMAGE", polaris_image.as_str()),
        ("FAKE_GCS_IMAGE", fake_gcs_image.as_str()),
        ("POLARIS_REALM", "POLARIS"),
        ("POLARIS_CLIENT_ID", "root"),
        ("POLARIS_CLIENT_SECRET", polaris_secret.as_str()),
        ("POLARIS_S3_ACCESS_KEY", polaris_s3_access.as_str()),
        ("POLARIS_S3_SECRET_KEY", polaris_s3_secret.as_str()),
        ("POLARIS_PORT", "18181"),
        ("POLARIS_MGMT_PORT", "18182"),
        ("POLARIS_S3_PORT", "19000"),
    ];

    let verification_queries = [
        "SELECT r_regionkey, r_name, r_comment FROM demo.region ORDER BY r_regionkey",
        "SELECT n_nationkey, n_name, n_regionkey FROM demo.nation ORDER BY n_nationkey",
        "SELECT l_returnflag, l_linestatus, count(*) AS cnt, round(sum(l_extendedprice * (1 - l_discount)), 2) AS revenue FROM demo.lineitem GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus",
    ];

    // ---------------- Part 1: Apache Polaris (OAuth2 + REST) ----------------
    let up = docker_compose_polaris(&repo, &polaris_project, &compose_envs, &["up", "-d"])?;
    ensure!(
        up.status.success(),
        "Polaris compose up failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&up.stdout),
        String::from_utf8_lossy(&up.stderr)
    );

    let polaris_result: Result<Vec<serde_json::Value>> = async {
        wait_http_ok(
            "http://127.0.0.1:19000/health/ready",
            Duration::from_secs(90),
        )
        .await?;
        wait_http_ok(
            "http://127.0.0.1:18182/q/health/ready",
            Duration::from_secs(120),
        )
        .await?;
        create_s3_bucket(
            "http://127.0.0.1:19000",
            &polaris_s3_access,
            &polaris_s3_secret,
            "polaris-wh",
        )
        .await?;

        let vended = setup_polaris_catalog(&PolarisCatalogSetup {
            polaris_base: "http://127.0.0.1:18181",
            realm: "POLARIS",
            client_id: "root",
            client_secret: &polaris_secret,
            catalog_name: "polaris_wh",
            bucket: "polaris-wh",
            external_s3_endpoint: "http://127.0.0.1:19000",
            internal_s3_endpoint: "http://polaris-s3:9000",
        })
        .await?;
        let delegation = if vended { "vended-credentials" } else { "none" };
        let polaris_cred = format!("root:{polaris_secret}");
        // When Polaris vends STS credentials (`vended == true`), intentionally pass NO AWS_*
        // or RUSTFS_* credentials to `rdl` to prove vended credentials work end-to-end.
        let mut polaris_envs = vec![
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "http://127.0.0.1:18181/api/catalog"),
            ("RDL_WAREHOUSE", "polaris_wh"),
            ("RDL_NAMESPACE", "demo"),
            ("RDL_CATALOG_AUTH", "oauth2"),
            ("RDL_CATALOG_CREDENTIAL", polaris_cred.as_str()),
            ("RDL_CATALOG_SCOPE", "PRINCIPAL_ROLE:ALL"),
            ("RDL_CATALOG_HEADER_POLARIS_REALM", "POLARIS"),
            ("RDL_CATALOG_ACCESS_DELEGATION", delegation),
        ];
        if !vended {
            polaris_envs.extend([
                ("AWS_ACCESS_KEY_ID", polaris_s3_access.as_str()),
                ("AWS_SECRET_ACCESS_KEY", polaris_s3_secret.as_str()),
                ("AWS_REGION", "us-east-1"),
                ("AWS_ENDPOINT_URL", "http://127.0.0.1:19000"),
            ]);
        }

        // Seed TPC-H SF0.1 into Polaris.
        let seed_out = run_rdl(&repo, None, &polaris_envs, &["seed", "tpch-sf0.1"])?;
        let seed_stdout = String::from_utf8_lossy(&seed_out.stdout);
        ensure!(
            seed_stdout.contains("demo.lineitem: Created, 600572 rows"),
            "unexpected seed output:\n{seed_stdout}"
        );
        ensure!(!seed_stdout.contains(&polaris_secret));

        // Check `rdl status` in rest mode.
        let status_out = run_rdl(&repo, None, &polaris_envs, &["status"])?;
        let status_stdout = String::from_utf8_lossy(&status_out.stdout);
        ensure!(
            status_stdout.contains("Warehouse polaris_wh: exists"),
            "{status_stdout}"
        );
        ensure!(
            status_stdout.contains("polaris_wh.demo tables: 8"),
            "{status_stdout}"
        );
        ensure!(!status_stdout.contains(&polaris_secret));
        ensure!(!status_stdout.contains(&polaris_s3_secret));

        // Capture query results from Polaris (via vended credentials).
        let mut results = Vec::new();
        for sql in &verification_queries {
            results.push(query_json(&repo, None, &polaris_envs, sql)?);
        }

        // Also verify `RDL_CATALOG_ACCESS_DELEGATION=none` using standard AWS_* env credentials.
        if vended {
            let no_delegation_envs = [
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:18181/api/catalog"),
                ("RDL_WAREHOUSE", "polaris_wh"),
                ("RDL_NAMESPACE", "demo"),
                ("RDL_CATALOG_AUTH", "oauth2"),
                ("RDL_CATALOG_CREDENTIAL", polaris_cred.as_str()),
                ("RDL_CATALOG_SCOPE", "PRINCIPAL_ROLE:ALL"),
                ("RDL_CATALOG_HEADER_POLARIS_REALM", "POLARIS"),
                ("RDL_CATALOG_ACCESS_DELEGATION", "none"),
                ("AWS_ACCESS_KEY_ID", polaris_s3_access.as_str()),
                ("AWS_SECRET_ACCESS_KEY", polaris_s3_secret.as_str()),
                ("AWS_REGION", "us-east-1"),
            ];
            let no_del_region =
                query_json(&repo, None, &no_delegation_envs, verification_queries[0])?;
            ensure!(
                no_del_region == results[0],
                "Polaris access_delegation=none mismatch: {no_del_region} != {}",
                results[0]
            );
        }

        // INSERT INTO and verify new snapshot is visible on a subsequent read.
        run_rdl(
            &repo,
            None,
            &polaris_envs,
            &[
                "sql",
                "-e",
                "INSERT INTO demo.region VALUES (5, 'ANTARCTICA', 't39 rest insert')",
            ],
        )?;
        let after_insert = query_json(
            &repo,
            None,
            &polaris_envs,
            "SELECT r_regionkey, r_name, r_comment FROM demo.region WHERE r_regionkey = 5",
        )?;
        ensure!(
            after_insert
                == serde_json::json!([{
                    "r_regionkey": 5,
                    "r_name": "ANTARCTICA",
                    "r_comment": "t39 rest insert"
                }]),
            "INSERT INTO row not visible in Polaris: {after_insert}"
        );

        // Wrong client secret -> clear auth error, secret must not appear in output.
        let wrong_secret = "wrong-secret-sentinel-t39-999";
        let bad_cred = format!("root:{wrong_secret}");
        let bad_envs = [
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "http://127.0.0.1:18181/api/catalog"),
            ("RDL_WAREHOUSE", "polaris_wh"),
            ("RDL_NAMESPACE", "demo"),
            ("RDL_CATALOG_AUTH", "oauth2"),
            ("RDL_CATALOG_CREDENTIAL", bad_cred.as_str()),
            ("RDL_CATALOG_SCOPE", "PRINCIPAL_ROLE:ALL"),
            ("RDL_CATALOG_HEADER_POLARIS_REALM", "POLARIS"),
        ];
        let bad_out = rdl_cmd(&repo, None, &bad_envs, &["sql", "-e", "SELECT 1"]).output()?;
        ensure!(!bad_out.status.success(), "wrong OAuth2 secret should fail");
        let bad_stdout = String::from_utf8_lossy(&bad_out.stdout);
        let bad_stderr = String::from_utf8_lossy(&bad_out.stderr);
        println!("Polaris wrong-secret stderr: {}", bad_stderr.trim());
        ensure!(
            !bad_stdout.contains(wrong_secret) && !bad_stderr.contains(wrong_secret),
            "wrong secret leaked!\nstdout: {bad_stdout}\nstderr: {bad_stderr}"
        );
        let lower_err = bad_stderr.to_ascii_lowercase();
        ensure!(
            lower_err.contains("401")
                || lower_err.contains("unauthorized")
                || lower_err.contains("notauthorized")
                || lower_err.contains("invalid_client")
                || lower_err.contains("invalid client"),
            "expected clear OAuth2 auth error, got:\n{bad_stderr}"
        );

        Ok(results)
    }
    .await;

    let down = docker_compose_polaris(
        &repo,
        &polaris_project,
        &compose_envs,
        &["down", "-v", "--remove-orphans"],
    )?;
    let polaris_results = polaris_result?;
    ensure!(
        down.status.success(),
        "Polaris compose down failed: {}",
        String::from_utf8_lossy(&down.stderr)
    );

    // ---------------- Part 2: Lakekeeper local vs rest parity ----------------
    let lk_root = env::temp_dir().join(format!(
        "rdl-rest-lk-{}",
        creds["RUSTFS_ACCESS_KEY"][..8].to_lowercase()
    ));
    fs::create_dir_all(lk_root.join("deploy"))?;
    fs::copy(
        repo.join("deploy/compose.yaml"),
        lk_root.join("deploy/compose.yaml"),
    )?;
    fs::copy(repo.join("versions.lock"), lk_root.join("versions.lock"))?;
    let _ = rdl_common::ensure_env(&lk_root.join("deploy/.env"), &versions)?;

    let lk_project = lk_root
        .file_name()
        .context("temp dir name")?
        .to_string_lossy()
        .into_owned();

    let lk_compose = |args: &[&str]| -> Result<Output> {
        Command::new("docker")
            .current_dir(&lk_root)
            .args(["compose", "-p", &lk_project, "--project-directory"])
            .arg(&lk_root)
            .arg("--env-file")
            .arg(lk_root.join("deploy/.env"))
            .args(["-f", "deploy/compose.yaml"])
            .args(args)
            .output()
            .context("run Lakekeeper docker compose")
    };

    let lk_up = lk_compose(&["up", "-d", "--wait", "--wait-timeout", "120"])?;
    ensure!(
        lk_up.status.success(),
        "Lakekeeper compose up failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&lk_up.stdout),
        String::from_utf8_lossy(&lk_up.stderr)
    );

    let lk_result: Result<()> = async {
        // Discover RustFS container's Docker bridge IP so both Lakekeeper (container) and
        // host-side `rdl` in `rest` mode (without endpoint rewriting) reach the exact same URL.
        let ps = lk_compose(&["ps", "-q", "rustfs"])?;
        ensure!(ps.status.success(), "compose ps -q rustfs failed");
        let cid = String::from_utf8(ps.stdout)?.trim().to_owned();
        ensure!(!cid.is_empty(), "missing rustfs container id");
        let inspect = Command::new("docker")
            .args([
                "inspect",
                "-f",
                "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                &cid,
            ])
            .output()?;
        ensure!(inspect.status.success(), "docker inspect rustfs failed");
        let rustfs_ip = String::from_utf8(inspect.stdout)?.trim().to_owned();
        ensure!(!rustfs_ip.is_empty(), "empty rustfs bridge IP");
        let shared_s3_endpoint = format!("http://{rustfs_ip}:9000");

        let local_envs = [("RDL_WAREHOUSE_S3_ENDPOINT", shared_s3_endpoint.as_str())];
        run_rdl(&lk_root, Some(&lk_root), &local_envs, &["init"])?;
        run_rdl(
            &lk_root,
            Some(&lk_root),
            &local_envs,
            &["seed", "tpch-sf0.1"],
        )?;

        let mut local_results = Vec::new();
        for sql in &verification_queries {
            local_results.push(query_json(&lk_root, Some(&lk_root), &local_envs, sql)?);
        }

        // Connect to the exact same Lakekeeper stack in `rest` mode with NO static S3 keys!
        let rest_lk_envs = [
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "http://127.0.0.1:8181/catalog"),
            ("RDL_WAREHOUSE", "lake"),
            ("RDL_NAMESPACE", "demo"),
            ("RDL_CATALOG_AUTH", "none"),
            ("RDL_CATALOG_ACCESS_DELEGATION", "vended-credentials"),
        ];
        let status_out = run_rdl(&lk_root, Some(&lk_root), &rest_lk_envs, &["status"])?;
        let status_stdout = String::from_utf8_lossy(&status_out.stdout);
        ensure!(
            status_stdout.contains("Warehouse lake: exists"),
            "{status_stdout}"
        );
        ensure!(
            status_stdout.contains("lake.demo tables: 8"),
            "{status_stdout}"
        );

        let mut rest_lk_results = Vec::new();
        for sql in &verification_queries {
            rest_lk_results.push(query_json(&lk_root, Some(&lk_root), &rest_lk_envs, sql)?);
        }

        for (idx, sql) in verification_queries.iter().enumerate() {
            ensure!(
                local_results[idx] == rest_lk_results[idx],
                "Lakekeeper local vs rest mismatch for `{sql}`:\nlocal={}\nrest={}",
                local_results[idx],
                rest_lk_results[idx]
            );
            ensure!(
                polaris_results[idx] == local_results[idx],
                "Polaris rest vs Lakekeeper local mismatch for `{sql}`:\npolaris={}\nlocal={}",
                polaris_results[idx],
                local_results[idx]
            );
        }
        Ok(())
    }
    .await;

    let lk_down = lk_compose(&["down", "-v", "--remove-orphans"]);
    let _ = fs::remove_dir_all(&lk_root);
    lk_result?;
    let lk_down = lk_down?;
    ensure!(
        lk_down.status.success(),
        "Lakekeeper compose down failed: {}",
        String::from_utf8_lossy(&lk_down.stderr)
    );

    println!(
        "it_catalog_rest passed in {:.1}s (Polaris OAuth2 seed/sql/INSERT/wrong-secret + Lakekeeper local/rest parity)",
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker Compose; optional GCS emulator test under /tmp/rdl-docker.lock"]
async fn it_storage_gcs_emulator() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let versions = VersionsLock::read(&repo)?;
    let rustfs_image = versions.image("rustfs")?.to_owned();
    let polaris_image = versions.image("polaris")?.to_owned();
    let fake_gcs_image = versions.image("fake_gcs_server")?.to_owned();

    let project = format!("rdl-gcs-emu-{}", std::process::id());
    let compose_envs = [
        ("RUSTFS_IMAGE", rustfs_image.as_str()),
        ("POLARIS_IMAGE", polaris_image.as_str()),
        ("FAKE_GCS_IMAGE", fake_gcs_image.as_str()),
        ("POLARIS_CLIENT_ID", "unused"),
        ("POLARIS_CLIENT_SECRET", "unused"),
        ("POLARIS_S3_ACCESS_KEY", "unused"),
        ("POLARIS_S3_SECRET_KEY", "unused"),
        ("FAKE_GCS_PORT", "14443"),
    ];

    let up = docker_compose_polaris(
        &repo,
        &project,
        &compose_envs,
        &["--profile", "gcs", "up", "-d", "fake-gcs"],
    )?;
    ensure!(
        up.status.success(),
        "fake-gcs up failed: {}",
        String::from_utf8_lossy(&up.stderr)
    );

    let test_res: Result<()> = async {
        wait_http_ok(
            "http://127.0.0.1:14443/storage/v1/b",
            Duration::from_secs(30),
        )
        .await?;
        let http = reqwest::Client::builder().no_proxy().build()?;
        let resp = http
            .post("http://127.0.0.1:14443/storage/v1/b")
            .json(&serde_json::json!({ "name": "t39-gcs-bucket" }))
            .send()
            .await?;
        ensure!(
            resp.status().is_success() || resp.status() == reqwest::StatusCode::CONFLICT,
            "create fake-gcs bucket failed: HTTP {}",
            resp.status()
        );

        let file_io = FileIOBuilder::new(std::sync::Arc::new(RestStorageFactory))
            .with_props([
                (GCS_SERVICE_HOST, "http://127.0.0.1:14443"),
                (GCS_NO_AUTH, "true"),
            ])
            .build();
        let path = "gs://t39-gcs-bucket/t39/hello.txt";
        file_io
            .new_output(path)?
            .write(Bytes::from_static(b"hello-gcs-opendal"))
            .await?;
        ensure!(file_io.exists(path).await?);
        let got = file_io.new_input(path)?.read().await?;
        ensure!(got == Bytes::from_static(b"hello-gcs-opendal"));
        file_io.delete(path).await?;
        Ok(())
    }
    .await;

    let down = docker_compose_polaris(
        &repo,
        &project,
        &compose_envs,
        &["--profile", "gcs", "down", "-v", "--remove-orphans"],
    )?;
    test_res?;
    ensure!(down.status.success());
    Ok(())
}
