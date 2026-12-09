use std::{collections::HashMap, fmt, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::{
    CatalogBuilder, Error, ErrorKind,
    io::{
        CLIENT_REGION, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, S3_ACCESS_KEY_ID,
        S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT, S3_PATH_STYLE_ACCESS,
        S3_REGION, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN, Storage, StorageConfig, StorageFactory,
    },
};
pub use iceberg_catalog_rest::RestCatalog;
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_AUTH_TYPE, REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE,
    RestCatalogBuilder,
};
use iceberg_storage_opendal::{OpenDalResolvingStorageFactory, OpenDalStorageFactory};
use rdl_common::{
    AccessDelegation, CatalogAuth, CatalogKind, Config, RestCatalogConfig, redact_secrets,
};
use serde::{Deserialize, Serialize};

/// Connection mode used only when `config.catalog_kind() == CatalogKind::Local`.
///
/// In `CatalogKind::Rest` mode both readers and writers share the exact same
/// REST catalog configuration and scheme-resolving storage factory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalStorageMode {
    /// Request vended credentials from Lakekeeper, rewrite S3 endpoint to the
    /// host RustFS URL, and fall back to local RustFS static keys (`rdl-sql`).
    VendedWithLocalRewrite,
    /// Request `client-managed` access and supply local RustFS static keys directly (`rdl-loader`).
    ClientManaged,
}

/// Storage backend selected from a table or file location URI in `rest` mode.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageBackend {
    S3,
    Adls,
    Gcs,
}

/// Determine which storage backend will handle `location` in `rest` mode.
pub fn storage_backend_for_location(location: &str) -> iceberg::Result<StorageBackend> {
    let scheme = location
        .split_once("://")
        .map(|(scheme, _)| scheme.to_ascii_lowercase())
        .ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("invalid storage location without URI scheme: {location}"),
            )
        })?;
    match scheme.as_str() {
        "s3" | "s3a" | "s3n" => Ok(StorageBackend::S3),
        "abfss" | "abfs" | "wasbs" | "wasb" => Ok(StorageBackend::Adls),
        "gs" | "gcs" => Ok(StorageBackend::Gcs),
        other => Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!("unsupported storage scheme '{other}' in location '{location}'"),
        )),
    }
}

/// Build the Iceberg REST catalog properties for `config`.
///
/// In `CatalogKind::Local` mode, the returned map is identical to the legacy
/// `rdl-sql` (`VendedWithLocalRewrite`) and `rdl-loader` (`ClientManaged`)
/// connection maps.
pub fn build_catalog_props(
    config: &Config,
    local_mode: LocalStorageMode,
) -> HashMap<String, String> {
    match config.catalog_kind() {
        CatalogKind::Local => build_local_props(config, local_mode),
        CatalogKind::Rest => match config.rest_catalog() {
            Some(rest) => build_rest_props(&config.warehouse, rest),
            // Unreachable for any `Config` constructed via `Config::from_*`.
            None => HashMap::new(),
        },
    }
}

fn build_local_props(config: &Config, local_mode: LocalStorageMode) -> HashMap<String, String> {
    let uri = format!(
        "{}/catalog",
        config.lakekeeper_url.as_str().trim_end_matches('/')
    );
    match local_mode {
        LocalStorageMode::VendedWithLocalRewrite => HashMap::from([
            (REST_CATALOG_PROP_URI.to_owned(), uri),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_owned(),
                config.warehouse.clone(),
            ),
            (
                "header.X-Iceberg-Access-Delegation".to_owned(),
                "vended-credentials".to_owned(),
            ),
        ]),
        LocalStorageMode::ClientManaged => {
            let (access, secret) = config.s3_credentials();
            // The loader writes as the configured RustFS client. In particular, a
            // session token from Lakekeeper must not be combined with these keys.
            [
                (REST_CATALOG_PROP_URI, uri),
                (REST_CATALOG_PROP_WAREHOUSE, config.warehouse.clone()),
                (
                    "header.X-Iceberg-Access-Delegation",
                    "client-managed".into(),
                ),
                (S3_ENDPOINT, config.s3_endpoint.to_string()),
                (S3_PATH_STYLE_ACCESS, "true".into()),
                (S3_REGION, rdl_common::S3_REGION.into()),
                (S3_ACCESS_KEY_ID, access.into()),
                (S3_SECRET_ACCESS_KEY, secret.into()),
                (S3_DISABLE_CONFIG_LOAD, "true".into()),
                (S3_DISABLE_EC2_METADATA, "true".into()),
            ]
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect()
        }
    }
}

fn build_rest_props(warehouse: &str, rest: &RestCatalogConfig) -> HashMap<String, String> {
    let mut props = HashMap::new();
    props.insert(
        REST_CATALOG_PROP_URI.to_owned(),
        rest.uri.as_str().trim_end_matches('/').to_owned(),
    );
    props.insert(REST_CATALOG_PROP_WAREHOUSE.to_owned(), warehouse.to_owned());

    match &rest.auth {
        CatalogAuth::None => {
            props.insert(REST_CATALOG_PROP_AUTH_TYPE.to_owned(), "none".to_owned());
        }
        CatalogAuth::Token(token) => {
            props.insert(REST_CATALOG_PROP_AUTH_TYPE.to_owned(), "oauth2".to_owned());
            props.insert("token".to_owned(), token.expose().to_owned());
        }
        CatalogAuth::OAuth2 {
            credential,
            oauth2_uri,
            scope,
        } => {
            props.insert(REST_CATALOG_PROP_AUTH_TYPE.to_owned(), "oauth2".to_owned());
            props.insert("credential".to_owned(), credential.expose().to_owned());
            props.insert("scope".to_owned(), scope.clone());
            if let Some(uri) = oauth2_uri {
                props.insert("oauth2-server-uri".to_owned(), uri.as_str().to_owned());
            }
        }
    }

    if rest.access_delegation == AccessDelegation::VendedCredentials {
        props.insert(
            "header.X-Iceberg-Access-Delegation".to_owned(),
            "vended-credentials".to_owned(),
        );
    }

    for (name, value) in &rest.headers {
        props.insert(format!("header.{name}"), value.expose().to_owned());
    }

    props
}

/// Connect to either the local Lakekeeper stack or a generic Iceberg REST catalog.
pub async fn connect_catalog(
    config: &Config,
    local_mode: LocalStorageMode,
) -> iceberg::Result<RestCatalog> {
    let props = build_catalog_props(config, local_mode);
    let storage_factory: Arc<dyn StorageFactory> = match config.catalog_kind() {
        CatalogKind::Local => match local_mode {
            LocalStorageMode::VendedWithLocalRewrite => {
                let (access, secret) = config.s3_credentials();
                Arc::new(RustFsStorage {
                    endpoint: config.s3_endpoint.to_string(),
                    fallback: Some((access.to_owned(), secret.to_owned())),
                })
            }
            LocalStorageMode::ClientManaged => Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }),
        },
        CatalogKind::Rest => Arc::new(RestStorageFactory),
    };

    RestCatalogBuilder::default()
        .with_storage_factory(storage_factory)
        .load(&config.warehouse, props)
        .await
        .map_err(|error| redact_iceberg_error(error, &config.secret_values()))
}

/// Return a redacted copy of `error` if its message or debug rendering contains any secret.
pub fn redact_iceberg_error(error: Error, secrets: &[&str]) -> Error {
    let rendered = format!("{error}");
    let debug_rendered = format!("{error:?}");
    let needs_scrub = secrets
        .iter()
        .copied()
        .filter(|secret| !secret.is_empty())
        .any(|secret| rendered.contains(secret) || debug_rendered.contains(secret));
    if !needs_scrub {
        return error;
    }
    Error::new(error.kind(), redact_secrets(&rendered, secrets))
}

/// Verify that catalog-supplied storage properties do not require remote signing,
/// which iceberg-rust 0.11 does not support.
pub fn check_remote_signing(config: &StorageConfig) -> iceberg::Result<()> {
    for (key, value) in config.props() {
        if (key == "s3.remote-signing-enabled" || key.ends_with(".remote-signing-enabled"))
            && is_truthy(value)
        {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "不支持远程签名：catalog 返回了 {key}={value}，iceberg-rust 0.11 暂不支持远程签名 (remote signing is not supported)"
                ),
            ));
        }
    }
    Ok(())
}

fn is_truthy(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "true" | "1" | "yes" | "t" | "on"
    )
}

/// Scheme-resolving storage factory for `rest` mode:
/// - rejects unsupported remote signing (`*.remote-signing-enabled=true`);
/// - selects S3 (`s3://`, `s3a://`), ADLS (`abfss://`), or GCS (`gs://`) from the table location;
/// - leaves endpoint, path-style, region, and default cloud credential chains untouched;
/// - redacts secrets from `Debug` output.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct RestStorageFactory;

impl fmt::Debug for RestStorageFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestStorageFactory").finish()
    }
}

#[typetag::serde(name = "RdlRestStorageFactory")]
impl StorageFactory for RestStorageFactory {
    fn build(&self, config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        check_remote_signing(config)?;
        let inner = OpenDalResolvingStorageFactory::new().build(config)?;
        Ok(Arc::new(RedactedStorage { inner }))
    }
}

/// Wrapper around `OpenDalResolvingStorage` whose `Debug` implementation does not
/// print stored configuration maps (which may contain vended cloud credentials).
#[derive(Serialize, Deserialize)]
struct RedactedStorage {
    inner: Arc<dyn Storage>,
}

impl fmt::Debug for RedactedStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestStorage").finish_non_exhaustive()
    }
}

#[async_trait]
#[typetag::serde(name = "RdlRedactedStorage")]
impl Storage for RedactedStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        self.inner.read(path).await
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        self.inner.reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> iceberg::Result<()> {
        self.inner.write(path, bs).await
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        self.inner.writer(path).await
    }

    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        self.inner.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        self.inner.delete_prefix(path).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        self.inner.delete_stream(paths).await
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        self.inner.new_input(path)
    }

    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        self.inner.new_output(path)
    }
}

#[derive(Deserialize, Serialize)]
struct RustFsStorage {
    endpoint: String,
    // The local fallback is process-local and must not be serialized.
    #[serde(skip)]
    fallback: Option<(String, String)>,
}

impl fmt::Debug for RustFsStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RustFsStorage").finish_non_exhaustive()
    }
}

impl RustFsStorage {
    fn storage_config(&self, config: &StorageConfig) -> iceberg::Result<StorageConfig> {
        // Lakekeeper advertises the container's S3 endpoint. A host-side CLI uses
        // the host endpoint while retaining the credential set for that store.
        let mut config = config.clone().with_props([
            (S3_ENDPOINT, self.endpoint.as_str()),
            (S3_PATH_STYLE_ACCESS, "true"),
            (S3_REGION, rdl_common::S3_REGION),
            (CLIENT_REGION, rdl_common::S3_REGION),
            (S3_DISABLE_CONFIG_LOAD, "true"),
            (S3_DISABLE_EC2_METADATA, "true"),
        ]);

        // The REST builder's local properties overwrite per-table properties.
        // Only add local credentials here, after inspecting the catalog's set.
        match (
            config.get(S3_ACCESS_KEY_ID),
            config.get(S3_SECRET_ACCESS_KEY),
        ) {
            (Some(access), Some(secret)) if !access.is_empty() && !secret.is_empty() => {}
            (None, None) if config.get(S3_SESSION_TOKEN).is_none() => {
                let (access, secret) = self.fallback.as_ref().ok_or_else(|| {
                    Error::new(ErrorKind::DataInvalid, "no RustFS credentials available")
                })?;
                config = config
                    .with_prop(S3_ACCESS_KEY_ID, access)
                    .with_prop(S3_SECRET_ACCESS_KEY, secret);
            }
            _ => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Lakekeeper returned an incomplete S3 credential set",
                ));
            }
        }
        Ok(config)
    }
}

#[typetag::serde(name = "RdlRustFsStorage")]
impl StorageFactory for RustFsStorage {
    fn build(&self, config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }
        .build(&self.storage_config(config)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::io::FileIOBuilder;

    fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn local_mode_props_match_pre_refactor_sql_and_loader_exactly() {
        let cfg = Config::from_map(&map(&[
            ("RDL_S3_ENDPOINT", "http://127.0.0.1:9000"),
            ("RDL_LAKEKEEPER_URL", "http://127.0.0.1:8181/"),
            ("RDL_WAREHOUSE", "lake"),
            ("RUSTFS_ACCESS_KEY", "ak-test"),
            ("RUSTFS_SECRET_KEY", "sk-test"),
        ]))
        .unwrap();

        // Exact 3-entry map previously generated in crates/rdl-sql/src/lakekeeper.rs.
        let sql_props = build_catalog_props(&cfg, LocalStorageMode::VendedWithLocalRewrite);
        let expected_sql = HashMap::from([
            (
                REST_CATALOG_PROP_URI.to_owned(),
                "http://127.0.0.1:8181/catalog".to_owned(),
            ),
            (REST_CATALOG_PROP_WAREHOUSE.to_owned(), "lake".to_owned()),
            (
                "header.X-Iceberg-Access-Delegation".to_owned(),
                "vended-credentials".to_owned(),
            ),
        ]);
        assert_eq!(sql_props, expected_sql);

        // Exact 10-entry map previously generated in crates/rdl-loader/src/lib.rs.
        let loader_props = build_catalog_props(&cfg, LocalStorageMode::ClientManaged);
        let expected_loader = HashMap::from([
            (
                REST_CATALOG_PROP_URI.to_owned(),
                "http://127.0.0.1:8181/catalog".to_owned(),
            ),
            (REST_CATALOG_PROP_WAREHOUSE.to_owned(), "lake".to_owned()),
            (
                "header.X-Iceberg-Access-Delegation".to_owned(),
                "client-managed".to_owned(),
            ),
            (S3_ENDPOINT.to_owned(), "http://127.0.0.1:9000/".to_owned()),
            (S3_PATH_STYLE_ACCESS.to_owned(), "true".to_owned()),
            (S3_REGION.to_owned(), rdl_common::S3_REGION.to_owned()),
            (S3_ACCESS_KEY_ID.to_owned(), "ak-test".to_owned()),
            (S3_SECRET_ACCESS_KEY.to_owned(), "sk-test".to_owned()),
            (S3_DISABLE_CONFIG_LOAD.to_owned(), "true".to_owned()),
            (S3_DISABLE_EC2_METADATA.to_owned(), "true".to_owned()),
        ]);
        assert_eq!(loader_props, expected_loader);
    }

    #[test]
    fn rest_mode_props_preserve_uri_and_do_not_force_local_s3_overrides() {
        let cfg = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "http://127.0.0.1:8181/api/catalog/"),
            ("RDL_WAREHOUSE", "polaris_wh"),
            ("RDL_CATALOG_AUTH", "oauth2"),
            ("RDL_CATALOG_CREDENTIAL", "root:s3cr3t"),
            (
                "RDL_CATALOG_OAUTH2_URI",
                "http://127.0.0.1:8181/api/catalog/v1/oauth/tokens",
            ),
            ("RDL_CATALOG_SCOPE", "PRINCIPAL_ROLE:ALL"),
            ("RDL_CATALOG_HEADER_POLARIS_REALM", "POLARIS"),
            ("RDL_CATALOG_ACCESS_DELEGATION", "vended-credentials"),
        ]))
        .unwrap();

        let sql_props = build_catalog_props(&cfg, LocalStorageMode::VendedWithLocalRewrite);
        let loader_props = build_catalog_props(&cfg, LocalStorageMode::ClientManaged);
        assert_eq!(sql_props, loader_props);

        let expected = HashMap::from([
            (
                REST_CATALOG_PROP_URI.to_owned(),
                "http://127.0.0.1:8181/api/catalog".to_owned(),
            ),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_owned(),
                "polaris_wh".to_owned(),
            ),
            (REST_CATALOG_PROP_AUTH_TYPE.to_owned(), "oauth2".to_owned()),
            ("credential".to_owned(), "root:s3cr3t".to_owned()),
            ("scope".to_owned(), "PRINCIPAL_ROLE:ALL".to_owned()),
            (
                "oauth2-server-uri".to_owned(),
                "http://127.0.0.1:8181/api/catalog/v1/oauth/tokens".to_owned(),
            ),
            (
                "header.X-Iceberg-Access-Delegation".to_owned(),
                "vended-credentials".to_owned(),
            ),
            ("header.polaris-realm".to_owned(), "POLARIS".to_owned()),
        ]);
        assert_eq!(sql_props, expected);

        // Must never inject local S3 overrides or disable cloud credential chains in rest mode.
        for forbidden in [
            S3_ENDPOINT,
            S3_PATH_STYLE_ACCESS,
            S3_REGION,
            CLIENT_REGION,
            S3_ACCESS_KEY_ID,
            S3_SECRET_ACCESS_KEY,
            S3_DISABLE_CONFIG_LOAD,
            S3_DISABLE_EC2_METADATA,
        ] {
            assert!(!sql_props.contains_key(forbidden), "unexpected {forbidden}");
        }

        // Access delegation `none` omits the header entirely.
        let no_delegation = Config::from_map(&map(&[
            ("RDL_CATALOG_KIND", "rest"),
            ("RDL_CATALOG_URI", "https://catalog.example.com"),
            ("RDL_CATALOG_AUTH", "token"),
            ("RDL_CATALOG_TOKEN", "pat-123"),
            ("RDL_CATALOG_ACCESS_DELEGATION", "none"),
        ]))
        .unwrap();
        let props = build_catalog_props(&no_delegation, LocalStorageMode::VendedWithLocalRewrite);
        assert!(!props.contains_key("header.X-Iceberg-Access-Delegation"));
        assert_eq!(props.get("token").map(String::as_str), Some("pat-123"));
        assert_eq!(
            props.get(REST_CATALOG_PROP_AUTH_TYPE).map(String::as_str),
            Some("oauth2")
        );
    }

    #[test]
    fn vended_credentials_win_and_use_the_configured_endpoint() -> iceberg::Result<()> {
        let factory = RustFsStorage {
            endpoint: "http://127.0.0.1:9000".into(),
            fallback: Some(("local-access".into(), "local-secret".into())),
        };
        let config = StorageConfig::new().with_props([
            (S3_ACCESS_KEY_ID, "vended-access"),
            (S3_SECRET_ACCESS_KEY, "vended-secret"),
            (S3_SESSION_TOKEN, "vended-token"),
            (S3_ENDPOINT, "http://rustfs:9000"),
        ]);
        let actual = factory.storage_config(&config)?;
        assert_eq!(
            actual.get(S3_ACCESS_KEY_ID).map(String::as_str),
            Some("vended-access")
        );
        assert_eq!(
            actual.get(S3_SECRET_ACCESS_KEY).map(String::as_str),
            Some("vended-secret")
        );
        assert_eq!(
            actual.get(S3_SESSION_TOKEN).map(String::as_str),
            Some("vended-token")
        );
        assert_eq!(
            actual.get(S3_ENDPOINT).map(String::as_str),
            Some("http://127.0.0.1:9000")
        );
        let fallback = factory.storage_config(&StorageConfig::new())?;
        assert_eq!(
            fallback.get(S3_ACCESS_KEY_ID).map(String::as_str),
            Some("local-access")
        );
        assert!(
            factory
                .storage_config(&StorageConfig::new().with_prop(S3_SESSION_TOKEN, "token-only"))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn storage_selection_by_location_supports_s3_adls_and_gcs() -> iceberg::Result<()> {
        assert_eq!(
            storage_backend_for_location("s3://bucket/warehouse/t1")?,
            StorageBackend::S3
        );
        assert_eq!(
            storage_backend_for_location("s3a://bucket/warehouse/t1")?,
            StorageBackend::S3
        );
        assert_eq!(
            storage_backend_for_location("abfss://lake@myacct.dfs.core.windows.net/warehouse/t1")?,
            StorageBackend::Adls
        );
        assert_eq!(
            storage_backend_for_location("gs://my-gcs-bucket/warehouse/t1")?,
            StorageBackend::Gcs
        );
        assert_eq!(
            storage_backend_for_location("hdfs://namenode:8020/warehouse/t1")
                .unwrap_err()
                .kind(),
            ErrorKind::FeatureUnsupported
        );

        let file_io = FileIOBuilder::new(Arc::new(RestStorageFactory)).build();
        for location in [
            "s3://bucket/table/metadata/v1.metadata.json",
            "s3a://bucket/table/metadata/v1.metadata.json",
            "abfss://fs@acct.dfs.core.windows.net/table/metadata/v1.metadata.json",
            "gs://bucket/table/metadata/v1.metadata.json",
        ] {
            let input = file_io.new_input(location)?;
            assert_eq!(input.location(), location);
        }
        assert_eq!(
            file_io
                .new_input("hdfs://namenode/table/meta.json")
                .unwrap_err()
                .kind(),
            ErrorKind::FeatureUnsupported
        );
        Ok(())
    }

    #[test]
    fn remote_signing_returns_explicit_unsupported_error() {
        let enabled = StorageConfig::new().with_prop("s3.remote-signing-enabled", "true");
        let err = RestStorageFactory.build(&enabled).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FeatureUnsupported);
        assert!(err.to_string().contains("不支持远程签名"), "{err}");

        let enabled_upper =
            StorageConfig::new().with_prop("rest.s3.remote-signing-enabled", "TRUE");
        assert!(RestStorageFactory.build(&enabled_upper).is_err());

        let disabled = StorageConfig::new().with_prop("s3.remote-signing-enabled", "false");
        assert!(RestStorageFactory.build(&disabled).is_ok());
    }

    #[test]
    fn rest_storage_debug_redacts_vended_secrets() -> iceberg::Result<()> {
        let config = StorageConfig::new().with_props([
            (S3_ACCESS_KEY_ID, "AKIA-VENDED-TEST"),
            (S3_SECRET_ACCESS_KEY, "vended-secret-do-not-leak"),
            (S3_SESSION_TOKEN, "vended-session-do-not-leak"),
        ]);
        let storage = RestStorageFactory.build(&config)?;
        let debug = format!("{storage:?}");
        assert!(!debug.contains("vended-secret-do-not-leak"), "{debug}");
        assert!(!debug.contains("vended-session-do-not-leak"), "{debug}");
        assert!(!debug.contains("AKIA-VENDED-TEST"), "{debug}");
        Ok(())
    }
}
