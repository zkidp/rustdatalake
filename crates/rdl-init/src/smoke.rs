use std::{
    collections::HashMap,
    env,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rdl_common::Config;
use reqwest::StatusCode;
use serde::Deserialize;
use tokio::{
    process::Command,
    time::{Instant, MissedTickBehavior, interval, timeout},
};

use crate::{HEALTH_INTERVAL, InitError, Result, api_url, lakekeeper};

/// Default freshness window for enabled streaming table snapshots (3 minutes).
pub const DEFAULT_MAX_SNAPSHOT_AGE: Duration = Duration::from_secs(180);

/// Expected TPC-H SF1 `demo.lineitem` row count.
pub const TPCH_SF1_LINEITEM_ROWS: u64 = 6_001_215;

/// Expected TPC-H SF0.1 `demo.lineitem` row count (CI fixture).
pub const TPCH_SF01_LINEITEM_ROWS: u64 = 600_572;

#[derive(Clone, Debug)]
pub enum CompactionCheck {
    Disabled,
    ComposeProject(PathBuf),
    Static(bool),
}

#[derive(Clone, Debug)]
pub struct SmokeCheckOptions {
    pub expected_lineitem_rows: Option<u64>,
    pub stream_tables: Vec<String>,
    pub max_snapshot_age: Duration,
    pub compaction: CompactionCheck,
}

impl Default for SmokeCheckOptions {
    fn default() -> Self {
        Self {
            expected_lineitem_rows: None,
            stream_tables: Vec::new(),
            max_snapshot_age: DEFAULT_MAX_SNAPSHOT_AGE,
            compaction: CompactionCheck::Disabled,
        }
    }
}

impl SmokeCheckOptions {
    pub fn is_empty(&self) -> bool {
        self.expected_lineitem_rows.is_none()
            && self.stream_tables.is_empty()
            && matches!(self.compaction, CompactionCheck::Disabled)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamSnapshotInfo {
    pub table: String,
    pub snapshot_id: i64,
    pub timestamp_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SmokeCheckReport {
    pub lineitem_rows: Option<u64>,
    pub stream_snapshots: Vec<StreamSnapshotInfo>,
    pub compaction_alive: Option<bool>,
}

#[derive(Deserialize)]
struct LoadTableResponse {
    metadata: TableMetadata,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct TableMetadata {
    current_snapshot_id: Option<i64>,
    #[serde(default)]
    snapshots: Vec<Snapshot>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Snapshot {
    snapshot_id: i64,
    timestamp_ms: i64,
    #[serde(default)]
    summary: HashMap<String, String>,
}

#[derive(Deserialize)]
struct ComposeService {
    #[serde(rename = "Service")]
    service: String,
    #[serde(rename = "State")]
    state: String,
    #[serde(rename = "Health", default)]
    health: String,
    #[serde(rename = "ExitCode", default)]
    exit_code: i64,
}

/// Step 8 smoke check:
/// 1. When seeded, verifies `<namespace>.lineitem` row count equals the expected count.
/// 2. For every enabled stream table, verifies a current snapshot exists and is no older
///    than `now - max_snapshot_age` (default 3 minutes).
/// 3. When compaction is enabled, verifies the `compactor` daemon container is alive.
pub async fn step_smoke_check(
    config: &Config,
    options: &SmokeCheckOptions,
) -> Result<SmokeCheckReport> {
    let needs_catalog =
        options.expected_lineitem_rows.is_some() || !options.stream_tables.is_empty();
    let warehouse_id = if needs_catalog {
        let catalog = lakekeeper::Lakekeeper::new(config.http(), &config.lakekeeper_url);
        Some(
            catalog
                .warehouse_id(&config.warehouse)
                .await?
                .ok_or_else(|| InitError::WarehouseMissing(config.warehouse.clone()))?,
        )
    } else {
        None
    };

    let lineitem_rows = if let Some(expected) = options.expected_lineitem_rows {
        let id = warehouse_id
            .as_deref()
            .ok_or_else(|| InitError::WarehouseMissing(config.warehouse.clone()))?;
        let actual = check_lineitem_rows(config, id, expected).await?;
        Some(actual)
    } else {
        None
    };

    let mut stream_snapshots = Vec::with_capacity(options.stream_tables.len());
    if !options.stream_tables.is_empty() {
        let id = warehouse_id
            .as_deref()
            .ok_or_else(|| InitError::WarehouseMissing(config.warehouse.clone()))?;
        for table in &options.stream_tables {
            let info =
                wait_for_fresh_stream_snapshot(config, id, table, options.max_snapshot_age).await?;
            stream_snapshots.push(info);
        }
    }

    let compaction_alive = match &options.compaction {
        CompactionCheck::Disabled => None,
        CompactionCheck::Static(alive) => {
            if *alive {
                Some(true)
            } else {
                return Err(InitError::SmokeCheck {
                    check: "compaction".into(),
                    message: "compactor daemon is not running".into(),
                });
            }
        }
        CompactionCheck::ComposeProject(root) => {
            check_compactor_daemon(root, config.health_timeout).await?;
            Some(true)
        }
    };

    Ok(SmokeCheckReport {
        lineitem_rows,
        stream_snapshots,
        compaction_alive,
    })
}

async fn check_lineitem_rows(config: &Config, warehouse_id: &str, expected: u64) -> Result<u64> {
    let check_name = format!("{}.lineitem", config.namespace);
    let table = fetch_table_metadata(config, warehouse_id, "lineitem")
        .await?
        .ok_or_else(|| InitError::SmokeCheck {
            check: check_name.clone(),
            message: "table does not exist".into(),
        })?;
    let snapshot = current_snapshot(&table.metadata).ok_or_else(|| InitError::SmokeCheck {
        check: check_name.clone(),
        message: "table has no current snapshot".into(),
    })?;
    let raw_count = snapshot
        .summary
        .get("total-records")
        .ok_or_else(|| InitError::SmokeCheck {
            check: check_name.clone(),
            message: format!(
                "snapshot {} summary is missing 'total-records'",
                snapshot.snapshot_id
            ),
        })?;
    let actual: u64 = raw_count.parse().map_err(|_| InitError::SmokeCheck {
        check: check_name.clone(),
        message: format!("invalid total-records value '{raw_count}'"),
    })?;
    if actual != expected {
        return Err(InitError::SmokeCheck {
            check: check_name,
            message: format!("expected {expected} rows, found {actual}"),
        });
    }
    tracing::debug!(table = %check_name, rows = actual, "verified lineitem row count");
    Ok(actual)
}

async fn wait_for_fresh_stream_snapshot(
    config: &Config,
    warehouse_id: &str,
    table_name: &str,
    max_age: Duration,
) -> Result<StreamSnapshotInfo> {
    let check_name = format!("{}.{table_name}", config.namespace);
    let max_age_ms = i64::try_from(max_age.as_millis()).unwrap_or(i64::MAX);
    let poll_step = HEALTH_INTERVAL
        .min(config.health_timeout / 4)
        .max(Duration::from_millis(50));
    let started = Instant::now();
    let mut last_reason = String::from("table has not committed a snapshot yet");

    let wait_result = timeout(config.health_timeout, async {
        let mut poll = interval(poll_step);
        poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            poll.tick().await;
            match fetch_table_metadata(config, warehouse_id, table_name).await {
                Ok(Some(table)) => {
                    if let Some(snapshot) = current_snapshot(&table.metadata) {
                        let now_ms = current_unix_ms()?;
                        let cutoff_ms = now_ms.saturating_sub(max_age_ms);
                        if snapshot.timestamp_ms >= cutoff_ms {
                            tracing::debug!(
                                table = %check_name,
                                snapshot_id = snapshot.snapshot_id,
                                timestamp_ms = snapshot.timestamp_ms,
                                elapsed = ?started.elapsed(),
                                "verified fresh stream table snapshot"
                            );
                            return Ok(StreamSnapshotInfo {
                                table: check_name.clone(),
                                snapshot_id: snapshot.snapshot_id,
                                timestamp_ms: snapshot.timestamp_ms,
                            });
                        }
                        let age_secs = now_ms.saturating_sub(snapshot.timestamp_ms) / 1000;
                        last_reason = format!(
                            "latest snapshot {} is {age_secs}s old (must be within {}s)",
                            snapshot.snapshot_id,
                            max_age.as_secs()
                        );
                    } else {
                        last_reason = "table exists but has no snapshots yet".into();
                    }
                }
                Ok(None) => {
                    last_reason = "table does not exist yet".into();
                }
                Err(error) => {
                    last_reason = error.to_string();
                }
            }
            tracing::debug!(
                table = %check_name,
                reason = %last_reason,
                "waiting for fresh stream snapshot"
            );
        }
    })
    .await;

    match wait_result {
        Ok(result) => result,
        Err(_) => Err(InitError::SmokeCheck {
            check: check_name,
            message: format!(
                "timed out after {:?} waiting for a snapshot within {}s: {last_reason}",
                config.health_timeout,
                max_age.as_secs()
            ),
        }),
    }
}

async fn fetch_table_metadata(
    config: &Config,
    warehouse_id: &str,
    table_name: &str,
) -> Result<Option<LoadTableResponse>> {
    let url = api_url(
        &config.lakekeeper_url,
        &[
            "catalog",
            "v1",
            warehouse_id,
            "namespaces",
            &config.namespace,
            "tables",
            table_name,
        ],
        "Lakekeeper",
    )?;
    let response = config
        .http()
        .get(url)
        .send()
        .await
        .map_err(|source| InitError::Http {
            operation: "load table metadata",
            source: source.without_url(),
        })?;
    if response.status() == StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !response.status().is_success() {
        return Err(InitError::Api {
            operation: "load table metadata",
            status: response.status(),
            kind: String::new(),
        });
    }
    let body = response
        .json::<LoadTableResponse>()
        .await
        .map_err(|source| InitError::Http {
            operation: "load table metadata",
            source: source.without_url(),
        })?;
    Ok(Some(body))
}

fn current_snapshot(metadata: &TableMetadata) -> Option<&Snapshot> {
    let current_id = metadata.current_snapshot_id.filter(|&id| id != -1)?;
    metadata
        .snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == current_id)
}

fn current_unix_ms() -> Result<i64> {
    let duration =
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| InitError::SmokeCheck {
                check: "clock".into(),
                message: "system clock is before UNIX_EPOCH".into(),
            })?;
    i64::try_from(duration.as_millis()).map_err(|_| InitError::SmokeCheck {
        check: "clock".into(),
        message: "system clock timestamp overflows i64 milliseconds".into(),
    })
}

async fn check_compactor_daemon(root: &Path, wait_limit: Duration) -> Result<()> {
    let env_file = env::var_os("RDL_ENV_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("deploy/.env"));
    let files: Vec<PathBuf> = [
        "compose.yaml",
        "compose.risingwave.yaml",
        "compose.arroyo.yaml",
        "compose.compaction.yaml",
    ]
    .into_iter()
    .map(|name| root.join("deploy").join(name))
    .filter(|path| path.is_file())
    .collect();

    let poll_step = HEALTH_INTERVAL
        .min(wait_limit / 4)
        .max(Duration::from_millis(50));

    let wait_result = timeout(wait_limit, async {
        let mut poll = interval(poll_step);
        poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            poll.tick().await;
            let mut command = Command::new("docker");
            command
                .current_dir(root)
                .args(["compose", "--project-directory"])
                .arg(root)
                .arg("--env-file")
                .arg(&env_file);
            for file in &files {
                command.arg("-f").arg(file);
            }
            command.args(["--profile", "*", "ps", "--all", "--format", "json"]);
            let output = command
                .output()
                .await
                .map_err(|error| InitError::SmokeCheck {
                    check: "compaction".into(),
                    message: format!("failed to execute docker compose ps: {error}"),
                })?;
            if !output.status.success() {
                return Err(InitError::SmokeCheck {
                    check: "compaction".into(),
                    message: format!("docker compose ps failed ({})", output.status),
                });
            }
            let stdout =
                String::from_utf8(output.stdout).map_err(|error| InitError::SmokeCheck {
                    check: "compaction".into(),
                    message: format!("invalid UTF-8 from docker compose ps: {error}"),
                })?;
            let services = parse_compose_services(&stdout)?;
            let Some(compactor) = services.into_iter().find(|s| s.service == "compactor") else {
                return Err(InitError::SmokeCheck {
                    check: "compaction".into(),
                    message: "compactor service container not found".into(),
                });
            };
            if compactor.state.eq_ignore_ascii_case("running") && compactor.exit_code == 0 {
                let health = compactor.health.trim().to_ascii_lowercase();
                if health.is_empty() || health == "healthy" {
                    tracing::debug!(
                        state = %compactor.state,
                        health = %compactor.health,
                        "verified compactor daemon is alive"
                    );
                    return Ok(());
                }
                if health == "starting" {
                    tracing::debug!("compactor daemon healthcheck is still starting");
                    continue;
                }
                return Err(InitError::SmokeCheck {
                    check: "compaction".into(),
                    message: format!("compactor daemon is unhealthy (health={health})"),
                });
            }
            return Err(InitError::SmokeCheck {
                check: "compaction".into(),
                message: format!(
                    "compactor daemon is not running (state={}, health={}, exit={})",
                    compactor.state, compactor.health, compactor.exit_code
                ),
            });
        }
    })
    .await;

    match wait_result {
        Ok(result) => result,
        Err(_) => Err(InitError::SmokeCheck {
            check: "compaction".into(),
            message: format!("compactor daemon did not become healthy within {wait_limit:?}"),
        }),
    }
}

fn parse_compose_services(text: &str) -> Result<Vec<ComposeService>> {
    if text.trim().is_empty() {
        return Ok(Vec::new());
    }
    if text.trim_start().starts_with('[') {
        return serde_json::from_str(text).map_err(|error| InitError::SmokeCheck {
            check: "compaction".into(),
            message: format!("cannot parse docker compose ps JSON: {error}"),
        });
    }
    serde_json::Deserializer::from_str(text)
        .into_iter::<ComposeService>()
        .map(|entry| {
            entry.map_err(|error| InitError::SmokeCheck {
                check: "compaction".into(),
                message: format!("cannot parse docker compose ps JSON stream: {error}"),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use reqwest::Url;
    use serde_json::json;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    use super::*;

    fn test_config(lakekeeper_url: &str, timeout: Duration) -> Config {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("rdl-smoke-unit-{}-{id}", std::process::id()));
        let deploy = dir.join("deploy");
        std::fs::create_dir_all(&deploy).expect("create temp deploy dir");
        std::fs::write(
            deploy.join(".env"),
            "RUSTFS_ACCESS_KEY=testak\nRUSTFS_SECRET_KEY=testsk\n",
        )
        .expect("write temp .env");
        let mut config = Config::from_project(&dir).expect("valid test config");
        let _ = std::fs::remove_dir_all(&dir);
        config.lakekeeper_url = Url::parse(lakekeeper_url).expect("valid mock URL");
        config.warehouse = "lake".into();
        config.namespace = "demo".into();
        config.health_timeout = timeout;
        config
    }

    async fn mount_warehouse(server: &MockServer) {
        Mock::given(method("GET"))
            .and(path("/management/v1/warehouse"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "warehouses": [
                    { "warehouse-id": "wh-1", "name": "lake" }
                ]
            })))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn smoke_check_passes_for_valid_lineitem_fresh_stream_and_live_compactor() -> Result<()> {
        let server = MockServer::start().await;
        mount_warehouse(&server).await;

        let now_ms = current_unix_ms()?;
        Mock::given(method("GET"))
            .and(path("/catalog/v1/wh-1/namespaces/demo/tables/lineitem"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "metadata": {
                    "current-snapshot-id": 101,
                    "snapshots": [
                        {
                            "snapshot-id": 101,
                            "timestamp-ms": now_ms - 5_000,
                            "summary": {
                                "operation": "append",
                                "total-records": "6001215"
                            }
                        }
                    ]
                }
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/catalog/v1/wh-1/namespaces/demo/tables/orders_rw"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "metadata": {
                    "current-snapshot-id": 202,
                    "snapshots": [
                        {
                            "snapshot-id": 202,
                            "timestamp-ms": now_ms - 30_000,
                            "summary": {
                                "operation": "append",
                                "total-records": "6000"
                            }
                        }
                    ]
                }
            })))
            .mount(&server)
            .await;

        let config = test_config(&server.uri(), Duration::from_secs(2));
        let options = SmokeCheckOptions {
            expected_lineitem_rows: Some(TPCH_SF1_LINEITEM_ROWS),
            stream_tables: vec!["orders_rw".into()],
            max_snapshot_age: DEFAULT_MAX_SNAPSHOT_AGE,
            compaction: CompactionCheck::Static(true),
        };
        let report = step_smoke_check(&config, &options).await?;
        assert_eq!(report.lineitem_rows, Some(6_001_215));
        assert_eq!(report.stream_snapshots.len(), 1);
        assert_eq!(report.stream_snapshots[0].table, "demo.orders_rw");
        assert_eq!(report.stream_snapshots[0].snapshot_id, 202);
        assert_eq!(report.compaction_alive, Some(true));
        Ok(())
    }

    #[tokio::test]
    async fn smoke_check_fails_on_lineitem_row_mismatch() -> Result<()> {
        let server = MockServer::start().await;
        mount_warehouse(&server).await;

        let now_ms = current_unix_ms()?;
        Mock::given(method("GET"))
            .and(path("/catalog/v1/wh-1/namespaces/demo/tables/lineitem"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "metadata": {
                    "current-snapshot-id": 101,
                    "snapshots": [
                        {
                            "snapshot-id": 101,
                            "timestamp-ms": now_ms,
                            "summary": { "total-records": "1234" }
                        }
                    ]
                }
            })))
            .mount(&server)
            .await;

        let config = test_config(&server.uri(), Duration::from_millis(200));
        let options = SmokeCheckOptions {
            expected_lineitem_rows: Some(TPCH_SF1_LINEITEM_ROWS),
            ..Default::default()
        };
        let err = step_smoke_check(&config, &options).await.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("demo.lineitem") && msg.contains("6001215") && msg.contains("1234"));
        Ok(())
    }

    #[tokio::test]
    async fn smoke_check_fails_on_stale_stream_snapshot() -> Result<()> {
        let server = MockServer::start().await;
        mount_warehouse(&server).await;

        let now_ms = current_unix_ms()?;
        Mock::given(method("GET"))
            .and(path("/catalog/v1/wh-1/namespaces/demo/tables/orders_rw"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "metadata": {
                    "current-snapshot-id": 202,
                    "snapshots": [
                        {
                            "snapshot-id": 202,
                            "timestamp-ms": now_ms - 240_000,
                            "summary": { "total-records": "6000" }
                        }
                    ]
                }
            })))
            .mount(&server)
            .await;

        let config = test_config(&server.uri(), Duration::from_millis(200));
        let options = SmokeCheckOptions {
            stream_tables: vec!["orders_rw".into()],
            max_snapshot_age: DEFAULT_MAX_SNAPSHOT_AGE,
            ..Default::default()
        };
        let err = step_smoke_check(&config, &options).await.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("demo.orders_rw") && msg.contains("must be within 180s"));
        Ok(())
    }

    #[tokio::test]
    async fn smoke_check_fails_on_dead_compactor() -> Result<()> {
        let config = test_config("http://127.0.0.1:8181", Duration::from_millis(200));
        let options = SmokeCheckOptions {
            compaction: CompactionCheck::Static(false),
            ..Default::default()
        };
        let err = step_smoke_check(&config, &options).await.unwrap_err();
        assert!(err.to_string().contains("compactor daemon is not running"));
        Ok(())
    }

    #[test]
    fn parses_compose_ps_json_formats() -> Result<()> {
        let single = r#"{"Service":"compactor","State":"running","Health":"healthy","ExitCode":0}"#;
        assert_eq!(parse_compose_services(single)?.len(), 1);
        assert_eq!(parse_compose_services(&format!("[{single}]"))?.len(), 1);
        assert_eq!(parse_compose_services("")?.len(), 0);
        Ok(())
    }
}
