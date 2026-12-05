use std::{
    collections::HashMap,
    env,
    path::{Path, PathBuf},
    time::Duration,
};

mod project;
pub use project::{ProjectError, VersionsLock, ensure_env, generate_credentials};

use aws_sdk_s3::{
    Client as S3Client,
    config::{BehaviorVersion, Credentials, Region, retry::RetryConfig, timeout::TimeoutConfig},
};
use reqwest::{Client as HttpClient, Url};
use thiserror::Error;

pub const S3_REGION: &str = "us-east-1";

pub fn s3_error_code<E: aws_sdk_s3::error::ProvideErrorMetadata>(
    error: &aws_sdk_s3::error::SdkError<E>,
) -> String {
    use aws_sdk_s3::error::SdkError;

    match error {
        SdkError::ServiceError(service) => {
            service.err().code().unwrap_or("S3 service error").into()
        }
        SdkError::DispatchFailure(_) => "connection to the S3 endpoint failed".into(),
        SdkError::TimeoutError(_) => "S3 request timed out".into(),
        SdkError::ResponseError(_) => "invalid response from the S3 endpoint".into(),
        _ => "could not prepare the S3 request".into(),
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("cannot read valid assignments from {0}")]
    EnvFile(PathBuf),
    #[error("{0} must be valid Unicode")]
    InvalidEnv(&'static str),
    #[error("missing required setting {0}")]
    Missing(&'static str),
    #[error("{0} must be an HTTP(S) URL without credentials, query, or fragment")]
    Url(&'static str),
    #[error("cannot build the HTTP client: {0}")]
    Http(#[from] reqwest::Error),
}

pub struct Config {
    pub s3_endpoint: Url,
    pub warehouse_s3_endpoint: Url,
    pub lakekeeper_url: Url,
    pub warehouse: String,
    pub namespace: String,
    pub health_timeout: Duration,
    s3_access_key: String,
    s3_secret_key: String,
    http: HttpClient,
}

impl Config {
    /// Read deploy/.env by default, with process variables taking precedence.
    /// RDL_ENV_FILE can select another file, for example for an isolated test stack.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_project(Path::new("."))
    }

    /// Resolve the default env file against the project root; explicit overrides
    /// retain their original meaning relative to the caller's working directory.
    pub fn from_project(root: &Path) -> Result<Self, ConfigError> {
        let override_path = env::var_os("RDL_ENV_FILE");
        let path = override_path
            .as_ref()
            .map_or_else(|| root.join("deploy/.env"), PathBuf::from);
        let mut file = HashMap::new();
        match dotenvy::from_path_iter(&path) {
            Ok(entries) => {
                for entry in entries {
                    let (key, value) = entry.map_err(|_| ConfigError::EnvFile(path.clone()))?;
                    file.insert(key, value);
                }
            }
            Err(dotenvy::Error::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound && override_path.is_none() => {}
            Err(_) => return Err(ConfigError::EnvFile(path)),
        }

        let value = |name| {
            env::var_os(name).map_or_else(
                || Ok(file.get(name).cloned()),
                |value| {
                    value
                        .into_string()
                        .map(Some)
                        .map_err(|_| ConfigError::InvalidEnv(name))
                },
            )
        };
        let setting = |name, default: &str| {
            let value = value(name)?.unwrap_or_else(|| default.to_owned());
            if value.trim().is_empty() {
                return Err(ConfigError::Missing(name));
            }
            Ok(value)
        };

        Ok(Self {
            s3_endpoint: endpoint(
                "RDL_S3_ENDPOINT",
                &setting("RDL_S3_ENDPOINT", "http://127.0.0.1:9000")?,
            )?,
            warehouse_s3_endpoint: endpoint(
                "RDL_WAREHOUSE_S3_ENDPOINT",
                &setting("RDL_WAREHOUSE_S3_ENDPOINT", "http://rustfs:9000")?,
            )?,
            lakekeeper_url: endpoint(
                "RDL_LAKEKEEPER_URL",
                &setting("RDL_LAKEKEEPER_URL", "http://127.0.0.1:8181")?,
            )?,
            warehouse: setting("RDL_WAREHOUSE", "lake")?,
            namespace: setting("RDL_NAMESPACE", "demo")?,
            health_timeout: Duration::from_secs(120),
            s3_access_key: setting("RUSTFS_ACCESS_KEY", "")?,
            s3_secret_key: setting("RUSTFS_SECRET_KEY", "")?,
            http: HttpClient::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(4))
                .timeout(Duration::from_secs(30))
                .build()?,
        })
    }

    pub fn http(&self) -> &HttpClient {
        &self.http
    }

    pub fn s3_credentials(&self) -> (&str, &str) {
        (&self.s3_access_key, &self.s3_secret_key)
    }

    pub fn s3(&self) -> S3Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(self.s3_endpoint.as_str())
            .region(Region::new(S3_REGION))
            .force_path_style(true)
            .credentials_provider(Credentials::new(
                &self.s3_access_key,
                &self.s3_secret_key,
                None,
                None,
                "rdl-env",
            ))
            .retry_config(RetryConfig::disabled())
            .timeout_config(
                TimeoutConfig::builder()
                    .operation_timeout(Duration::from_secs(30))
                    .build(),
            )
            .build();
        S3Client::from_conf(config)
    }
}

fn endpoint(name: &'static str, value: &str) -> Result<Url, ConfigError> {
    let url = Url::parse(value).map_err(|_| ConfigError::Url(name))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ConfigError::Url(name));
    }
    Ok(url)
}
