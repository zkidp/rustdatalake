use std::{
    collections::{BTreeMap, HashMap},
    env, fmt,
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

mod project;
pub use project::{ProjectError, VersionsLock, ensure_env, generate_credentials};

use aws_sdk_s3::{
    Client as S3Client,
    config::{BehaviorVersion, Credentials, Region, retry::RetryConfig, timeout::TimeoutConfig},
};
use reqwest::{
    Client as HttpClient, Url,
    header::{HeaderName, HeaderValue},
};
use thiserror::Error;

pub const S3_REGION: &str = "us-east-1";
pub const DEFAULT_OAUTH2_SCOPE: &str = "catalog";
pub const HEADER_ENV_PREFIX: &str = "RDL_CATALOG_HEADER_";

const KNOWN_ENV_KEYS: &[&str] = &[
    "RDL_CATALOG_KIND",
    "RDL_CATALOG_URI",
    "RDL_CATALOG_AUTH",
    "RDL_CATALOG_TOKEN",
    "RDL_CATALOG_CREDENTIAL",
    "RDL_CATALOG_OAUTH2_URI",
    "RDL_CATALOG_SCOPE",
    "RDL_CATALOG_ACCESS_DELEGATION",
    "RDL_S3_ENDPOINT",
    "RDL_WAREHOUSE_S3_ENDPOINT",
    "RDL_LAKEKEEPER_URL",
    "RDL_WAREHOUSE",
    "RDL_NAMESPACE",
    "RUSTFS_ACCESS_KEY",
    "RUSTFS_SECRET_KEY",
];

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

/// Wrapper for secret values that never prints its contents via `Debug`
/// and intentionally does not implement `Display`.
#[derive(Clone, Eq, PartialEq)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

/// Replace any occurrence of configured secret values with `[REDACTED]`.
pub fn redact_secrets(text: &str, secrets: &[&str]) -> String {
    let mut unique: Vec<&str> = secrets
        .iter()
        .copied()
        .filter(|secret| !secret.is_empty())
        .collect();
    // Replace longer secrets first so substrings do not leave partial fragments behind.
    unique.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    unique.dedup();
    let mut output = text.to_owned();
    for secret in unique {
        if output.contains(secret) {
            output = output.replace(secret, "[REDACTED]");
        }
    }
    output
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CatalogKind {
    #[default]
    Local,
    Rest,
}

impl fmt::Display for CatalogKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Local => "local",
            Self::Rest => "rest",
        })
    }
}

impl FromStr for CatalogKind {
    type Err = ConfigError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "local" => Ok(Self::Local),
            "rest" => Ok(Self::Rest),
            _ => Err(ConfigError::InvalidSetting {
                name: "RDL_CATALOG_KIND",
                reason: "expected 'local' or 'rest'".into(),
            }),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AccessDelegation {
    #[default]
    VendedCredentials,
    None,
}

impl fmt::Display for AccessDelegation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::VendedCredentials => "vended-credentials",
            Self::None => "none",
        })
    }
}

impl FromStr for AccessDelegation {
    type Err = ConfigError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "vended-credentials" => Ok(Self::VendedCredentials),
            "none" => Ok(Self::None),
            _ => Err(ConfigError::InvalidSetting {
                name: "RDL_CATALOG_ACCESS_DELEGATION",
                reason: "expected 'vended-credentials' or 'none'".into(),
            }),
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
pub enum CatalogAuth {
    None,
    Token(SecretString),
    OAuth2 {
        credential: SecretString,
        oauth2_uri: Option<Url>,
        scope: String,
    },
}

impl CatalogAuth {
    pub fn kind_label(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Token(_) => "token",
            Self::OAuth2 { .. } => "oauth2",
        }
    }

    pub fn secret_values(&self) -> Vec<&str> {
        match self {
            Self::None => Vec::new(),
            Self::Token(token) => vec![token.expose()],
            Self::OAuth2 { credential, .. } => {
                let raw = credential.expose();
                let mut secrets = vec![raw];
                if let Some((_, secret)) = raw.split_once(':')
                    && !secret.is_empty()
                {
                    secrets.push(secret);
                }
                secrets
            }
        }
    }
}

impl fmt::Debug for CatalogAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Token(token) => f.debug_tuple("Token").field(token).finish(),
            Self::OAuth2 {
                credential,
                oauth2_uri,
                scope,
            } => f
                .debug_struct("OAuth2")
                .field("credential", credential)
                .field("oauth2_uri", oauth2_uri)
                .field("scope", scope)
                .finish(),
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct RestCatalogConfig {
    pub uri: Url,
    pub auth: CatalogAuth,
    pub headers: BTreeMap<String, SecretString>,
    pub access_delegation: AccessDelegation,
}

impl RestCatalogConfig {
    pub fn secret_values(&self) -> Vec<&str> {
        let mut secrets = self.auth.secret_values();
        for value in self.headers.values() {
            if !value.is_empty() {
                secrets.push(value.expose());
            }
        }
        secrets
    }
}

impl fmt::Debug for RestCatalogConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted_headers: BTreeMap<&str, &str> = self
            .headers
            .keys()
            .map(|name| (name.as_str(), "[REDACTED]"))
            .collect();
        f.debug_struct("RestCatalogConfig")
            .field("uri", &self.uri)
            .field("auth", &self.auth)
            .field("headers", &redacted_headers)
            .field("access_delegation", &self.access_delegation)
            .finish()
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("cannot read valid assignments from {0}")]
    EnvFile(PathBuf),
    #[error("{0} must be valid Unicode")]
    InvalidEnv(&'static str),
    #[error("{0} must be valid Unicode")]
    InvalidEnvKey(String),
    #[error("missing required setting {0}")]
    Missing(&'static str),
    #[error("{0} must be an HTTP(S) URL without credentials, query, or fragment")]
    Url(&'static str),
    #[error("invalid value for {name}: {reason}")]
    InvalidSetting { name: &'static str, reason: String },
    #[error("conflicting catalog settings: {0}")]
    Conflict(String),
    #[error("invalid header name in {0}")]
    InvalidHeaderName(String),
    #[error("invalid header value in {0}")]
    InvalidHeaderValue(String),
    #[error("duplicate header '{header}' defined by multiple {HEADER_ENV_PREFIX}* variables")]
    DuplicateHeader { header: String },
    #[error("cannot build the HTTP client: {0}")]
    Http(#[from] reqwest::Error),
}

/// Convert the `<NAME>` suffix of `RDL_CATALOG_HEADER_<NAME>` into a normalized HTTP header name.
///
/// Rules:
/// - `__` (double underscore) decodes to a literal `_`;
/// - single `_` decodes to `-`;
/// - ASCII letters are lowercased to match standard HTTP header normalization;
/// - the result must be a valid HTTP header name (`HeaderName`) and cannot be
///   `x-iceberg-access-delegation` (controlled by `RDL_CATALOG_ACCESS_DELEGATION`).
pub fn header_name_from_env_suffix(raw_suffix: &str) -> Result<String, ConfigError> {
    let env_name = format!("{HEADER_ENV_PREFIX}{raw_suffix}");
    if raw_suffix.is_empty() {
        return Err(ConfigError::InvalidHeaderName(env_name));
    }
    let mut out = String::with_capacity(raw_suffix.len());
    let mut chars = raw_suffix.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '_' {
            if chars.peek() == Some(&'_') {
                chars.next();
                out.push('_');
            } else {
                out.push('-');
            }
        } else {
            out.push(ch.to_ascii_lowercase());
        }
    }
    let header = HeaderName::from_bytes(out.as_bytes())
        .map_err(|_| ConfigError::InvalidHeaderName(env_name))?;
    let normalized = header.as_str().to_owned();
    if normalized == "x-iceberg-access-delegation" {
        return Err(ConfigError::Conflict(
            "use RDL_CATALOG_ACCESS_DELEGATION instead of RDL_CATALOG_HEADER_X_ICEBERG_ACCESS_DELEGATION"
                .into(),
        ));
    }
    Ok(normalized)
}

pub struct Config {
    pub catalog_kind: CatalogKind,
    pub rest_catalog: Option<RestCatalogConfig>,
    pub s3_endpoint: Url,
    pub warehouse_s3_endpoint: Url,
    pub lakekeeper_url: Url,
    pub warehouse: String,
    pub namespace: String,
    pub health_timeout: Duration,
    s3_access_key: SecretString,
    s3_secret_key: SecretString,
    http: HttpClient,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("catalog_kind", &self.catalog_kind)
            .field("rest_catalog", &self.rest_catalog)
            .field("s3_endpoint", &self.s3_endpoint)
            .field("warehouse_s3_endpoint", &self.warehouse_s3_endpoint)
            .field("lakekeeper_url", &self.lakekeeper_url)
            .field("warehouse", &self.warehouse)
            .field("namespace", &self.namespace)
            .field("health_timeout", &self.health_timeout)
            .field("s3_access_key", &self.s3_access_key)
            .field("s3_secret_key", &self.s3_secret_key)
            .finish_non_exhaustive()
    }
}

/// Detect the configured `RDL_CATALOG_KIND` from process environment and env file
/// without validating the remaining settings.
pub fn detect_catalog_kind(root: &Path) -> Result<CatalogKind, ConfigError> {
    if let Some(raw) = env::var_os("RDL_CATALOG_KIND") {
        let value = raw
            .into_string()
            .map_err(|_| ConfigError::InvalidEnv("RDL_CATALOG_KIND"))?;
        return value.parse();
    }
    let file = read_env_file(root)?;
    match file.get("RDL_CATALOG_KIND") {
        Some(value) => value.parse(),
        None => Ok(CatalogKind::Local),
    }
}

/// Detect `RDL_CATALOG_KIND` using process environment and optional `RDL_ENV_FILE`
/// (without requiring `deploy/compose.yaml` to exist).
pub fn detect_catalog_kind_from_env() -> Result<CatalogKind, ConfigError> {
    if let Some(raw) = env::var_os("RDL_CATALOG_KIND") {
        let value = raw
            .into_string()
            .map_err(|_| ConfigError::InvalidEnv("RDL_CATALOG_KIND"))?;
        return value.parse();
    }
    if let Some(override_path) = env::var_os("RDL_ENV_FILE") {
        let path = PathBuf::from(override_path);
        let file = read_explicit_env_file(&path)?;
        if let Some(value) = file.get("RDL_CATALOG_KIND") {
            return value.parse();
        }
    }
    Ok(CatalogKind::Local)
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
        let mut merged = read_env_file(root)?;

        for &name in KNOWN_ENV_KEYS {
            if let Some(raw) = env::var_os(name) {
                let value = raw
                    .into_string()
                    .map_err(|_| ConfigError::InvalidEnv(name))?;
                merged.insert(name.to_owned(), value);
            }
        }

        for (raw_key, raw_val) in env::vars_os() {
            let Some(key) = raw_key.to_str() else {
                continue;
            };
            if is_header_env_key(key) {
                let value = raw_val
                    .into_string()
                    .map_err(|_| ConfigError::InvalidEnvKey(key.to_owned()))?;
                // Process environment takes precedence over env-file entries with the same header.
                let suffix = header_env_suffix(key);
                if let Ok(normalized) = header_name_from_env_suffix(suffix) {
                    merged.retain(|existing_key, _| {
                        if !is_header_env_key(existing_key) {
                            return true;
                        }
                        header_name_from_env_suffix(header_env_suffix(existing_key))
                            .is_ok_and(|existing_norm| existing_norm != normalized)
                    });
                }
                merged.insert(key.to_owned(), value);
            }
        }

        Self::from_map(&merged)
    }

    /// Parse configuration from an in-memory key-value map (primarily for unit tests
    /// and callers supplying explicit settings without mutating process environment).
    pub fn from_map(entries: &HashMap<String, String>) -> Result<Self, ConfigError> {
        let raw_value = |name: &'static str| entries.get(name).map(String::as_str);
        let setting = |name: &'static str, default: &str| {
            let value = raw_value(name).unwrap_or(default);
            if value.trim().is_empty() {
                return Err(ConfigError::Missing(name));
            }
            Ok(value.to_owned())
        };

        let catalog_kind = match raw_value("RDL_CATALOG_KIND") {
            Some(raw) => raw.parse::<CatalogKind>()?,
            None => CatalogKind::Local,
        };

        let warehouse = setting("RDL_WAREHOUSE", "lake")?;
        let namespace = setting("RDL_NAMESPACE", "demo")?;
        let s3_endpoint = endpoint(
            "RDL_S3_ENDPOINT",
            &setting("RDL_S3_ENDPOINT", "http://127.0.0.1:9000")?,
        )?;
        let warehouse_s3_endpoint = endpoint(
            "RDL_WAREHOUSE_S3_ENDPOINT",
            &setting("RDL_WAREHOUSE_S3_ENDPOINT", "http://rustfs:9000")?,
        )?;
        let lakekeeper_url = endpoint(
            "RDL_LAKEKEEPER_URL",
            &setting("RDL_LAKEKEEPER_URL", "http://127.0.0.1:8181")?,
        )?;

        let (rest_catalog, s3_access_key, s3_secret_key) = match catalog_kind {
            CatalogKind::Local => (
                None,
                SecretString::new(setting("RUSTFS_ACCESS_KEY", "")?),
                SecretString::new(setting("RUSTFS_SECRET_KEY", "")?),
            ),
            CatalogKind::Rest => {
                let rest = parse_rest_catalog(entries)?;
                let access = raw_value("RUSTFS_ACCESS_KEY").unwrap_or_default();
                let secret = raw_value("RUSTFS_SECRET_KEY").unwrap_or_default();
                (
                    Some(rest),
                    SecretString::new(access),
                    SecretString::new(secret),
                )
            }
        };

        Ok(Self {
            catalog_kind,
            rest_catalog,
            s3_endpoint,
            warehouse_s3_endpoint,
            lakekeeper_url,
            warehouse,
            namespace,
            health_timeout: Duration::from_secs(120),
            s3_access_key,
            s3_secret_key,
            http: HttpClient::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(4))
                .timeout(Duration::from_secs(30))
                .build()?,
        })
    }

    pub fn catalog_kind(&self) -> CatalogKind {
        self.catalog_kind
    }

    pub fn rest_catalog(&self) -> Option<&RestCatalogConfig> {
        self.rest_catalog.as_ref()
    }

    pub fn http(&self) -> &HttpClient {
        &self.http
    }

    pub fn s3_credentials(&self) -> (&str, &str) {
        (self.s3_access_key.expose(), self.s3_secret_key.expose())
    }

    /// All non-empty secrets held by this configuration, for output/error redaction.
    pub fn secret_values(&self) -> Vec<&str> {
        let mut secrets = Vec::new();
        if !self.s3_access_key.is_empty() {
            secrets.push(self.s3_access_key.expose());
        }
        if !self.s3_secret_key.is_empty() {
            secrets.push(self.s3_secret_key.expose());
        }
        if let Some(rest) = &self.rest_catalog {
            secrets.extend(rest.secret_values());
        }
        secrets
    }

    pub fn s3(&self) -> S3Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(self.s3_endpoint.as_str())
            .region(Region::new(S3_REGION))
            .force_path_style(true)
            .credentials_provider(Credentials::new(
                self.s3_access_key.expose(),
                self.s3_secret_key.expose(),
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

fn parse_rest_catalog(entries: &HashMap<String, String>) -> Result<RestCatalogConfig, ConfigError> {
    let raw = |name: &'static str| entries.get(name).map(String::as_str);
    let non_empty = |name: &'static str| raw(name).filter(|value| !value.trim().is_empty());

    let uri_raw = non_empty("RDL_CATALOG_URI").ok_or(ConfigError::Missing("RDL_CATALOG_URI"))?;
    let uri = endpoint("RDL_CATALOG_URI", uri_raw.trim())?;

    let auth_mode = match raw("RDL_CATALOG_AUTH") {
        None => "none".to_owned(),
        Some(value) => value.trim().to_ascii_lowercase(),
    };

    let token = non_empty("RDL_CATALOG_TOKEN");
    let credential = non_empty("RDL_CATALOG_CREDENTIAL");
    let oauth2_uri_raw = non_empty("RDL_CATALOG_OAUTH2_URI");
    let scope_raw = raw("RDL_CATALOG_SCOPE");

    let auth = match auth_mode.as_str() {
        "none" => {
            if token.is_some() {
                return Err(ConfigError::Conflict(
                    "RDL_CATALOG_TOKEN is set while RDL_CATALOG_AUTH=none; set RDL_CATALOG_AUTH=token"
                        .into(),
                ));
            }
            if credential.is_some() {
                return Err(ConfigError::Conflict(
                    "RDL_CATALOG_CREDENTIAL is set while RDL_CATALOG_AUTH=none; set RDL_CATALOG_AUTH=oauth2"
                        .into(),
                ));
            }
            if oauth2_uri_raw.is_some() {
                return Err(ConfigError::Conflict(
                    "RDL_CATALOG_OAUTH2_URI is only valid when RDL_CATALOG_AUTH=oauth2".into(),
                ));
            }
            if scope_raw.is_some_and(|value| !value.trim().is_empty()) {
                return Err(ConfigError::Conflict(
                    "RDL_CATALOG_SCOPE is only valid when RDL_CATALOG_AUTH=oauth2".into(),
                ));
            }
            CatalogAuth::None
        }
        "token" => {
            if credential.is_some() {
                return Err(ConfigError::Conflict(
                    "RDL_CATALOG_CREDENTIAL cannot be set when RDL_CATALOG_AUTH=token".into(),
                ));
            }
            if oauth2_uri_raw.is_some() {
                return Err(ConfigError::Conflict(
                    "RDL_CATALOG_OAUTH2_URI cannot be set when RDL_CATALOG_AUTH=token".into(),
                ));
            }
            if scope_raw.is_some_and(|value| !value.trim().is_empty()) {
                return Err(ConfigError::Conflict(
                    "RDL_CATALOG_SCOPE cannot be set when RDL_CATALOG_AUTH=token".into(),
                ));
            }
            let token = token.ok_or(ConfigError::Missing("RDL_CATALOG_TOKEN"))?;
            CatalogAuth::Token(SecretString::new(token))
        }
        "oauth2" => {
            if token.is_some() {
                return Err(ConfigError::Conflict(
                    "RDL_CATALOG_TOKEN cannot be set when RDL_CATALOG_AUTH=oauth2".into(),
                ));
            }
            let cred = credential.ok_or(ConfigError::Missing("RDL_CATALOG_CREDENTIAL"))?;
            // Validate `client_id:client_secret` without ever echoing the value in errors.
            match cred.split_once(':') {
                Some((client_id, client_secret))
                    if !client_id.trim().is_empty() && !client_secret.trim().is_empty() => {}
                _ => {
                    return Err(ConfigError::InvalidSetting {
                        name: "RDL_CATALOG_CREDENTIAL",
                        reason: "expected 'client_id:client_secret' with non-empty client_id and client_secret"
                            .into(),
                    });
                }
            }
            let oauth2_uri = match oauth2_uri_raw {
                Some(raw_url) => Some(endpoint("RDL_CATALOG_OAUTH2_URI", raw_url.trim())?),
                None => None,
            };
            let scope = match scope_raw {
                None => DEFAULT_OAUTH2_SCOPE.to_owned(),
                Some(value) if !value.trim().is_empty() => value.trim().to_owned(),
                Some(_) => {
                    return Err(ConfigError::InvalidSetting {
                        name: "RDL_CATALOG_SCOPE",
                        reason: "must not be empty when set".into(),
                    });
                }
            };
            CatalogAuth::OAuth2 {
                credential: SecretString::new(cred),
                oauth2_uri,
                scope,
            }
        }
        _ => {
            return Err(ConfigError::InvalidSetting {
                name: "RDL_CATALOG_AUTH",
                reason: "expected 'none', 'token', or 'oauth2'".into(),
            });
        }
    };

    let access_delegation = match raw("RDL_CATALOG_ACCESS_DELEGATION") {
        None => AccessDelegation::VendedCredentials,
        Some(value) => value.parse::<AccessDelegation>()?,
    };

    let mut header_keys: Vec<&String> = entries
        .keys()
        .filter(|key| is_header_env_key(key))
        .collect();
    header_keys.sort();

    let mut headers = BTreeMap::new();
    for key in header_keys {
        let suffix = header_env_suffix(key);
        let header_name = header_name_from_env_suffix(suffix)?;
        let value = &entries[key];
        HeaderValue::from_str(value).map_err(|_| ConfigError::InvalidHeaderValue(key.clone()))?;
        if headers
            .insert(header_name.clone(), SecretString::new(value.clone()))
            .is_some()
        {
            return Err(ConfigError::DuplicateHeader {
                header: header_name,
            });
        }
    }

    Ok(RestCatalogConfig {
        uri,
        auth,
        headers,
        access_delegation,
    })
}

fn is_header_env_key(key: &str) -> bool {
    #[cfg(windows)]
    {
        key.len() >= HEADER_ENV_PREFIX.len()
            && key[..HEADER_ENV_PREFIX.len()].eq_ignore_ascii_case(HEADER_ENV_PREFIX)
    }
    #[cfg(not(windows))]
    {
        key.starts_with(HEADER_ENV_PREFIX)
    }
}

fn header_env_suffix(key: &str) -> &str {
    &key[HEADER_ENV_PREFIX.len()..]
}

fn read_env_file(root: &Path) -> Result<HashMap<String, String>, ConfigError> {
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
    Ok(file)
}

fn read_explicit_env_file(path: &Path) -> Result<HashMap<String, String>, ConfigError> {
    let mut file = HashMap::new();
    let entries = dotenvy::from_path_iter(path).map_err(|_| ConfigError::EnvFile(path.into()))?;
    for entry in entries {
        let (key, value) = entry.map_err(|_| ConfigError::EnvFile(path.into()))?;
        file.insert(key, value);
    }
    Ok(file)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn local_mode_is_default_and_requires_rustfs_keys() {
        assert!(matches!(
            Config::from_map(&map(&[])),
            Err(ConfigError::Missing("RUSTFS_ACCESS_KEY"))
        ));

        let cfg = Config::from_map(&map(&[
            ("RUSTFS_ACCESS_KEY", "ak-local"),
            ("RUSTFS_SECRET_KEY", "sk-local"),
        ]))
        .unwrap();
        assert_eq!(cfg.catalog_kind(), CatalogKind::Local);
        assert!(cfg.rest_catalog().is_none());
        assert_eq!(cfg.warehouse, "lake");
        assert_eq!(cfg.namespace, "demo");
        assert_eq!(cfg.s3_credentials(), ("ak-local", "sk-local"));
    }

    #[test]
    fn rest_mode_parses_none_token_and_oauth2_auth() {
        // none auth (default when RDL_CATALOG_AUTH omitted), no RUSTFS keys required.
        let none_cfg = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "https://catalog.example.com/api/catalog"),
            ("RDL_WAREHOUSE", "my_wh"),
            ("RDL_NAMESPACE", "analytics"),
        ]))
        .unwrap();
        assert_eq!(none_cfg.catalog_kind(), CatalogKind::Rest);
        assert_eq!(none_cfg.warehouse, "my_wh");
        assert_eq!(none_cfg.namespace, "analytics");
        let rest = none_cfg.rest_catalog().unwrap();
        assert_eq!(rest.uri.as_str(), "https://catalog.example.com/api/catalog");
        assert_eq!(rest.auth, CatalogAuth::None);
        assert_eq!(rest.access_delegation, AccessDelegation::VendedCredentials);

        // token auth + access delegation none.
        let token_cfg = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "REST"),
            (
                "RDL_CATALOG_URI",
                "https://workspace.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest",
            ),
            ("RDL_CATALOG_AUTH", "token"),
            ("RDL_CATALOG_TOKEN", "dapi-super-secret-token"),
            ("RDL_CATALOG_ACCESS_DELEGATION", "none"),
        ]))
        .unwrap();
        let rest = token_cfg.rest_catalog().unwrap();
        assert_eq!(
            rest.auth,
            CatalogAuth::Token(SecretString::new("dapi-super-secret-token"))
        );
        assert_eq!(rest.access_delegation, AccessDelegation::None);

        // oauth2 auth with defaults.
        let oauth_default = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "http://127.0.0.1:8181/api/catalog"),
            ("RDL_CATALOG_AUTH", "oauth2"),
            ("RDL_CATALOG_CREDENTIAL", "root:s3cr3t"),
        ]))
        .unwrap();
        let rest = oauth_default.rest_catalog().unwrap();
        assert_eq!(
            rest.auth,
            CatalogAuth::OAuth2 {
                credential: SecretString::new("root:s3cr3t"),
                oauth2_uri: None,
                scope: "catalog".into(),
            }
        );

        // oauth2 auth with explicit oauth2 URI and scope.
        let oauth_custom = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            (
                "RDL_CATALOG_URI",
                "https://acct.snowflakecomputing.com/polaris/api/catalog",
            ),
            ("RDL_CATALOG_AUTH", "oauth2"),
            ("RDL_CATALOG_CREDENTIAL", "svc-client:top-secret-999"),
            (
                "RDL_CATALOG_OAUTH2_URI",
                "https://acct.snowflakecomputing.com/polaris/api/catalog/v1/oauth/tokens",
            ),
            ("RDL_CATALOG_SCOPE", "PRINCIPAL_ROLE:ALL"),
        ]))
        .unwrap();
        let rest = oauth_custom.rest_catalog().unwrap();
        assert_eq!(
            rest.auth,
            CatalogAuth::OAuth2 {
                credential: SecretString::new("svc-client:top-secret-999"),
                oauth2_uri: Some(
                    Url::parse(
                        "https://acct.snowflakecomputing.com/polaris/api/catalog/v1/oauth/tokens"
                    )
                    .unwrap()
                ),
                scope: "PRINCIPAL_ROLE:ALL".into(),
            }
        );
    }

    #[test]
    fn rest_mode_rejects_missing_and_conflicting_settings() {
        // Missing URI.
        assert!(matches!(
            Config::from_map(&map(&[("RDL_CATALOG_KIND", "rest")])),
            Err(ConfigError::Missing("RDL_CATALOG_URI"))
        ));

        // Invalid kind.
        assert!(matches!(
            Config::from_map(&map(&[("RDL_CATALOG_KIND", "glue")])),
            Err(ConfigError::InvalidSetting {
                name: "RDL_CATALOG_KIND",
                ..
            })
        ));

        // Invalid auth mode.
        assert!(matches!(
            Config::from_map(&map(&[
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_AUTH", "sigv4"),
            ])),
            Err(ConfigError::InvalidSetting {
                name: "RDL_CATALOG_AUTH",
                ..
            })
        ));

        // Missing token for token auth.
        assert!(matches!(
            Config::from_map(&map(&[
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_AUTH", "token"),
            ])),
            Err(ConfigError::Missing("RDL_CATALOG_TOKEN"))
        ));

        // Missing credential for oauth2 auth.
        assert!(matches!(
            Config::from_map(&map(&[
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_AUTH", "oauth2"),
            ])),
            Err(ConfigError::Missing("RDL_CATALOG_CREDENTIAL"))
        ));

        // Malformed credential (missing colon or empty parts).
        for bad in ["onlysecret999", ":supersecret999", "id:"] {
            let err = Config::from_map(&map(&[
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_AUTH", "oauth2"),
                ("RDL_CATALOG_CREDENTIAL", bad),
            ]))
            .unwrap_err();
            assert!(matches!(
                err,
                ConfigError::InvalidSetting {
                    name: "RDL_CATALOG_CREDENTIAL",
                    ..
                }
            ));
            // Error must never echo the invalid credential value.
            assert!(!err.to_string().contains("onlysecret999"));
            assert!(!err.to_string().contains("supersecret999"));
        }

        // Auth/parameter mismatches.
        let mismatches = [
            vec![
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_AUTH", "none"),
                ("RDL_CATALOG_TOKEN", "leaked-tok"),
            ],
            vec![
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_AUTH", "none"),
                ("RDL_CATALOG_CREDENTIAL", "id:leaked-sec"),
            ],
            vec![
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_AUTH", "token"),
                ("RDL_CATALOG_TOKEN", "tok"),
                ("RDL_CATALOG_CREDENTIAL", "id:leaked-sec"),
            ],
            vec![
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_AUTH", "token"),
                ("RDL_CATALOG_TOKEN", "tok"),
                ("RDL_CATALOG_SCOPE", "PRINCIPAL_ROLE:ALL"),
            ],
            vec![
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_AUTH", "oauth2"),
                ("RDL_CATALOG_CREDENTIAL", "id:sec"),
                ("RDL_CATALOG_TOKEN", "leaked-tok"),
            ],
        ];
        for case in mismatches {
            let err = Config::from_map(&map(&case)).unwrap_err();
            assert!(matches!(err, ConfigError::Conflict(_)), "{err}");
            assert!(!err.to_string().contains("leaked-tok"));
            assert!(!err.to_string().contains("leaked-sec"));
        }

        // Invalid access delegation.
        assert!(matches!(
            Config::from_map(&map(&[
                ("RDL_CATALOG_KIND", "rest"),
                ("RDL_CATALOG_URI", "http://127.0.0.1:8181"),
                ("RDL_CATALOG_ACCESS_DELEGATION", "remote-signing"),
            ])),
            Err(ConfigError::InvalidSetting {
                name: "RDL_CATALOG_ACCESS_DELEGATION",
                ..
            })
        ));

        // Credentials embedded in catalog URI are rejected without leaking them.
        let url_err = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            (
                "RDL_CATALOG_URI",
                "https://user:pass-secret@example.com/api",
            ),
        ]))
        .unwrap_err();
        assert!(matches!(url_err, ConfigError::Url("RDL_CATALOG_URI")));
        assert!(!url_err.to_string().contains("pass-secret"));
    }

    #[test]
    fn header_env_conversion_and_validation() {
        assert_eq!(
            header_name_from_env_suffix("POLARIS_REALM").unwrap(),
            "polaris-realm"
        );
        assert_eq!(
            header_name_from_env_suffix("X_CUSTOM_TENANT_ID").unwrap(),
            "x-custom-tenant-id"
        );
        assert_eq!(
            header_name_from_env_suffix("X__LITERAL_PART").unwrap(),
            "x_literal-part"
        );
        assert!(header_name_from_env_suffix("").is_err());
        assert!(header_name_from_env_suffix("BAD HEADER").is_err());
        assert!(matches!(
            header_name_from_env_suffix("X_ICEBERG_ACCESS_DELEGATION"),
            Err(ConfigError::Conflict(_))
        ));

        let cfg = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "https://catalog.example.com"),
            ("RDL_CATALOG_HEADER_POLARIS_REALM", "POLARIS"),
            ("RDL_CATALOG_HEADER_X_API_KEY", "hdr-secret-42"),
        ]))
        .unwrap();
        let headers = &cfg.rest_catalog().unwrap().headers;
        assert_eq!(headers["polaris-realm"].expose(), "POLARIS");
        assert_eq!(headers["x-api-key"].expose(), "hdr-secret-42");

        // Invalid header value (newline) must not leak the secret value in error text.
        let bad_val_err = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "https://catalog.example.com"),
            ("RDL_CATALOG_HEADER_X_API_KEY", "bad-secret-value\r\n"),
        ]))
        .unwrap_err();
        assert!(matches!(bad_val_err, ConfigError::InvalidHeaderValue(_)));
        assert!(!bad_val_err.to_string().contains("bad-secret-value"));
    }

    #[test]
    fn debug_and_redaction_never_expose_secrets() {
        let local_cfg = Config::from_map(&map(&[
            ("RUSTFS_ACCESS_KEY", "ak-very-secret-local"),
            ("RUSTFS_SECRET_KEY", "sk-very-secret-local"),
        ]))
        .unwrap();
        let local_dbg = format!("{local_cfg:?}");
        assert!(!local_dbg.contains("ak-very-secret-local"), "{local_dbg}");
        assert!(!local_dbg.contains("sk-very-secret-local"), "{local_dbg}");
        assert!(local_dbg.contains("[REDACTED]"));

        let token_cfg = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "https://catalog.example.com"),
            ("RDL_CATALOG_AUTH", "token"),
            ("RDL_CATALOG_TOKEN", "tok-never-print-me"),
            ("RDL_CATALOG_HEADER_X_API_KEY", "hdr-never-print-me"),
        ]))
        .unwrap();
        let token_dbg = format!("{token_cfg:?}");
        assert!(!token_dbg.contains("tok-never-print-me"), "{token_dbg}");
        assert!(!token_dbg.contains("hdr-never-print-me"), "{token_dbg}");
        assert!(token_dbg.contains("x-api-key"));
        assert!(token_dbg.contains("[REDACTED]"));

        let oauth_cfg = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "https://catalog.example.com"),
            ("RDL_CATALOG_AUTH", "oauth2"),
            ("RDL_CATALOG_CREDENTIAL", "my-client:oauth-never-print-me"),
            ("RDL_CATALOG_HEADER_AUTHORIZATION", "Custom hdr-auth-secret"),
        ]))
        .unwrap();
        let oauth_dbg = format!("{oauth_cfg:?}");
        assert!(!oauth_dbg.contains("oauth-never-print-me"), "{oauth_dbg}");
        assert!(!oauth_dbg.contains("my-client"), "{oauth_dbg}");
        assert!(!oauth_dbg.contains("hdr-auth-secret"), "{oauth_dbg}");

        let raw_err = "request failed for my-client:oauth-never-print-me with oauth-never-print-me and Custom hdr-auth-secret";
        let scrubbed = redact_secrets(raw_err, &oauth_cfg.secret_values());
        assert!(!scrubbed.contains("oauth-never-print-me"), "{scrubbed}");
        assert!(!scrubbed.contains("hdr-auth-secret"), "{scrubbed}");
        assert!(scrubbed.contains("[REDACTED]"));
    }
}
