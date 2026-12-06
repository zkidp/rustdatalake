use std::{fmt, path::PathBuf, time::Duration};

use rdl_common::{Config, s3_error_code};
use reqwest::Url;
use thiserror::Error;
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};

pub mod lakekeeper;
pub mod risingwave;

pub use risingwave::{RISINGWAVE_DEFAULT_ENABLE_COMPACTION, step_stream_risingwave};

const HEALTH_INTERVAL: Duration = Duration::from_secs(2);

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
        bucket: &'static str,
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
}

type Result<T> = std::result::Result<T, InitError>;

pub async fn step_buckets(config: &Config) -> Result<StepOutcome> {
    wait_for_health(config, "RustFS", &config.s3_endpoint, &["health", "ready"]).await?;
    let s3 = config.s3();
    let mut created = false;
    for bucket in ["lake", "stream-state"] {
        // RustFS can return 200 for a repeated CreateBucket in us-east-1.
        match s3.head_bucket().bucket(bucket).send().await {
            Ok(_) => continue,
            Err(error)
                if error
                    .raw_response()
                    .is_some_and(|response| response.status().as_u16() == 404) => {}
            Err(error) => {
                return Err(InitError::Bucket {
                    operation: "check",
                    bucket,
                    reason: s3_error_code(&error),
                });
            }
        }
        match s3.create_bucket().bucket(bucket).send().await {
            Ok(_) => created = true,
            Err(error) => {
                if let Some(service) = error.as_service_error()
                    && service.is_bucket_already_owned_by_you()
                {
                    continue;
                }
                return Err(InitError::Bucket {
                    operation: "create",
                    bucket,
                    reason: s3_error_code(&error),
                });
            }
        }
    }
    Ok(if created {
        StepOutcome::Created
    } else {
        StepOutcome::AlreadyExists
    })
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
