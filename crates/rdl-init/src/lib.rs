use std::{env, fmt, path::PathBuf, time::Duration};

use rdl_common::{Config, s3_error_code};
use reqwest::Url;
use thiserror::Error;
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};

pub mod lakekeeper;
pub mod risingwave;
pub mod smoke;

pub use risingwave::{RISINGWAVE_DEFAULT_ENABLE_COMPACTION, step_stream_risingwave};
pub use smoke::{
    CompactionCheck, DEFAULT_MAX_SNAPSHOT_AGE, SmokeCheckOptions, SmokeCheckReport,
    StreamSnapshotInfo, TPCH_SF01_LINEITEM_ROWS, TPCH_SF1_LINEITEM_ROWS, step_smoke_check,
};

const HEALTH_INTERVAL: Duration = Duration::from_secs(2);
pub const S3_HEALTH_PATH_ENV: &str = "RDL_S3_HEALTH_PATH";

/// S3-compatible storage readiness probe path.
///
/// RustFS exposes `/health/ready`, whereas MinIO (used in Stack M / Stack J) exposes
/// `/minio/health/ready`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum S3HealthPath {
    RustFs,
    Minio,
    Custom(Vec<String>),
}

impl S3HealthPath {
    /// Parse a readiness probe path such as `/health/ready` or `/minio/health/ready`.
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim().trim_matches('/');
        if trimmed.is_empty() {
            return Err(InitError::InvalidHealthPath(raw.to_owned()));
        }
        let segments: Vec<String> = trimmed.split('/').map(str::to_owned).collect();
        if segments
            .iter()
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
        {
            return Err(InitError::InvalidHealthPath(raw.to_owned()));
        }
        match segments
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice()
        {
            ["health", "ready"] => Ok(Self::RustFs),
            ["minio", "health", "ready"] => Ok(Self::Minio),
            _ => Ok(Self::Custom(segments)),
        }
    }

    /// Select the S3 readiness probe path from `RDL_S3_HEALTH_PATH` (if set) or the
    /// configured warehouse S3 endpoint (`http://minio:...` -> MinIO, otherwise RustFS).
    pub fn from_config(config: &Config) -> Result<Self> {
        if let Ok(raw) = env::var(S3_HEALTH_PATH_ENV)
            && !raw.trim().is_empty()
        {
            return Self::parse(&raw);
        }
        Ok(Self::infer_from_endpoint(&config.warehouse_s3_endpoint))
    }

    /// Infer the default health check path from a warehouse S3 endpoint URL.
    pub fn infer_from_endpoint(warehouse_s3_endpoint: &Url) -> Self {
        if warehouse_s3_endpoint
            .host_str()
            .is_some_and(|host| host.to_ascii_lowercase().contains("minio"))
        {
            Self::Minio
        } else {
            Self::RustFs
        }
    }

    pub fn service_name(&self) -> &'static str {
        match self {
            Self::RustFs => "RustFS",
            Self::Minio => "MinIO",
            Self::Custom(_) => "S3",
        }
    }

    pub fn segments(&self) -> Vec<&str> {
        match self {
            Self::RustFs => vec!["health", "ready"],
            Self::Minio => vec!["minio", "health", "ready"],
            Self::Custom(segments) => segments.iter().map(String::as_str).collect(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StepOutcome {
    Created,
    AlreadyExists,
    Verified,
}

impl fmt::Display for StepOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Created => "Created",
            Self::AlreadyExists => "AlreadyExists",
            Self::Verified => "Verified",
        })
    }
}

#[derive(Debug, Error)]
pub enum InitError {
    #[error("{service} did not become ready within {timeout:?}")]
    Unhealthy {
        service: &'static str,
        timeout: Duration,
    },
    #[error("cannot {operation} S3 bucket {bucket}: {reason}")]
    Bucket {
        operation: &'static str,
        bucket: String,
        reason: String,
    },
    #[error("Lakekeeper {operation}: {source}")]
    Http {
        operation: &'static str,
        #[source]
        source: reqwest::Error,
    },
    #[error("Lakekeeper {operation}: HTTP {status}{kind}")]
    Api {
        operation: &'static str,
        status: reqwest::StatusCode,
        kind: String,
    },
    #[error("Lakekeeper warehouse {0} was not found")]
    WarehouseMissing(String),
    #[error("warehouse configuration differs in: {0}")]
    WarehouseMismatch(String),
    #[error("cannot append an API path to {0}")]
    InvalidBase(&'static str),
    #[error("invalid S3 health check path: {0:?}")]
    InvalidHealthPath(String),
    #[error("cannot read RisingWave SQL file {path}: {source}")]
    RisingWaveSqlIo {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid RisingWave configuration: {0}")]
    RisingWaveConfig(String),
    #[error("RisingWave {operation}: {message}")]
    RisingWaveQuery {
        operation: &'static str,
        message: String,
    },
    #[error("smoke check failed ({check}): {message}")]
    SmokeCheck { check: String, message: String },
}

type Result<T> = std::result::Result<T, InitError>;

pub async fn step_buckets(config: &Config) -> Result<StepOutcome> {
    let health = S3HealthPath::from_config(config)?;
    step_buckets_with_health(config, &health).await
}

pub async fn step_buckets_with_health(
    config: &Config,
    health: &S3HealthPath,
) -> Result<StepOutcome> {
    let segments = health.segments();
    wait_for_health(
        config,
        health.service_name(),
        &config.s3_endpoint,
        &segments,
    )
    .await?;
    let mut created = false;
    for bucket in [lakekeeper::DEFAULT_BUCKET, "stream-state"] {
        if ensure_bucket(config, bucket).await? == StepOutcome::Created {
            created = true;
        }
    }
    Ok(if created {
        StepOutcome::Created
    } else {
        StepOutcome::AlreadyExists
    })
}

/// Idempotently create one bucket on the configured S3 endpoint (RustFS).
///
/// Unlike [`step_buckets`], this does not wait for the endpoint to become healthy.
pub async fn ensure_bucket(config: &Config, bucket: &str) -> Result<StepOutcome> {
    let s3 = config.s3();
    // RustFS can return 200 for a repeated CreateBucket in us-east-1.
    match s3.head_bucket().bucket(bucket).send().await {
        Ok(_) => return Ok(StepOutcome::AlreadyExists),
        Err(error)
            if error
                .raw_response()
                .is_some_and(|response| response.status().as_u16() == 404) => {}
        Err(error) => {
            return Err(InitError::Bucket {
                operation: "check",
                bucket: bucket.to_owned(),
                reason: s3_error_code(&error),
            });
        }
    }
    match s3.create_bucket().bucket(bucket).send().await {
        Ok(_) => Ok(StepOutcome::Created),
        Err(error) => {
            if let Some(service) = error.as_service_error()
                && service.is_bucket_already_owned_by_you()
            {
                return Ok(StepOutcome::AlreadyExists);
            }
            Err(InitError::Bucket {
                operation: "create",
                bucket: bucket.to_owned(),
                reason: s3_error_code(&error),
            })
        }
    }
}

/// Idempotently create (or verify) a warehouse named after `bucket`, with the same
/// storage settings as the `rdl init` warehouse but backed by `bucket`.
pub async fn ensure_warehouse_for_bucket(config: &Config, bucket: &str) -> Result<StepOutcome> {
    lakekeeper::Lakekeeper::new(config.http(), &config.lakekeeper_url)
        .ensure_warehouse(
            bucket,
            &lakekeeper::CreateWarehouseRequest::for_bucket(config, bucket, bucket),
        )
        .await
}

/// Idempotently create a single-level namespace in the named warehouse.
pub async fn ensure_namespace_in(
    config: &Config,
    warehouse: &str,
    namespace: &str,
) -> Result<StepOutcome> {
    let catalog = lakekeeper::Lakekeeper::new(config.http(), &config.lakekeeper_url);
    let id = catalog
        .warehouse_id(warehouse)
        .await?
        .ok_or_else(|| InitError::WarehouseMissing(warehouse.to_owned()))?;
    catalog.ensure_namespace(&id, namespace).await
}

pub async fn step_bootstrap(config: &Config) -> Result<StepOutcome> {
    wait_for_health(config, "Lakekeeper", &config.lakekeeper_url, &["health"]).await?;
    lakekeeper::Lakekeeper::new(config.http(), &config.lakekeeper_url)
        .bootstrap()
        .await
}

pub async fn step_warehouse(config: &Config) -> Result<StepOutcome> {
    lakekeeper::Lakekeeper::new(config.http(), &config.lakekeeper_url)
        .ensure_warehouse(
            config.warehouse.as_str(),
            &lakekeeper::CreateWarehouseRequest::new(config),
        )
        .await
}

pub async fn step_namespace(config: &Config) -> Result<StepOutcome> {
    let catalog = lakekeeper::Lakekeeper::new(config.http(), &config.lakekeeper_url);
    let id = catalog
        .warehouse_id(&config.warehouse)
        .await?
        .ok_or_else(|| InitError::WarehouseMissing(config.warehouse.clone()))?;
    catalog.ensure_namespace(&id, &config.namespace).await
}

async fn wait_for_health(
    config: &Config,
    service: &'static str,
    base: &Url,
    path: &[&str],
) -> Result<()> {
    let url = api_url(base, path, service)?;
    let started = Instant::now();
    timeout(config.health_timeout, async {
        let mut poll = interval(HEALTH_INTERVAL);
        poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            poll.tick().await;
            if let Ok(response) = config
                .http()
                .get(url.clone())
                .timeout(HEALTH_INTERVAL)
                .send()
                .await
            {
                if response.status().is_success() {
                    tracing::debug!(service, elapsed = ?started.elapsed(), "service is ready");
                    break;
                }
                tracing::debug!(service, status = %response.status(), "service is not ready");
            }
        }
    })
    .await
    .map_err(|_| InitError::Unhealthy {
        service,
        timeout: config.health_timeout,
    })
}

fn api_url(base: &Url, path: &[&str], service: &'static str) -> Result<Url> {
    let mut url = base.clone();
    url.path_segments_mut()
        .map_err(|_| InitError::InvalidBase(service))?
        .pop_if_empty()
        .extend(path.iter().copied());
    Ok(url)
}

#[cfg(test)]
mod tests {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    use super::*;

    #[test]
    fn parses_and_infers_s3_health_paths() -> Result<()> {
        assert_eq!(S3HealthPath::parse("/health/ready")?, S3HealthPath::RustFs);
        assert_eq!(
            S3HealthPath::parse("/minio/health/ready")?,
            S3HealthPath::Minio
        );
        assert_eq!(
            S3HealthPath::parse("custom/probe/")?,
            S3HealthPath::Custom(vec!["custom".into(), "probe".into()])
        );
        assert!(S3HealthPath::parse("").is_err());
        assert!(S3HealthPath::parse("/../ready").is_err());

        let rustfs_url = Url::parse("http://rustfs:9000").expect("valid constant URL");
        let minio_url = Url::parse("http://minio:9000").expect("valid constant URL");
        assert_eq!(
            S3HealthPath::infer_from_endpoint(&rustfs_url),
            S3HealthPath::RustFs
        );
        assert_eq!(
            S3HealthPath::infer_from_endpoint(&minio_url),
            S3HealthPath::Minio
        );
        Ok(())
    }

    #[tokio::test]
    async fn wait_for_health_supports_minio_and_rustfs_paths() -> Result<()> {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/minio/health/ready"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/health/ready"))
            .respond_with(ResponseTemplate::new(403))
            .expect(0)
            .mount(&server)
            .await;

        let base = Url::parse(&server.uri()).expect("valid mock URL");
        let minio = S3HealthPath::Minio;
        let url = api_url(&base, &minio.segments(), minio.service_name())?;
        let response = reqwest::Client::new()
            .get(url)
            .send()
            .await
            .map_err(|source| InitError::Http {
                operation: "health",
                source,
            })?;
        assert!(response.status().is_success());
        Ok(())
    }
}
