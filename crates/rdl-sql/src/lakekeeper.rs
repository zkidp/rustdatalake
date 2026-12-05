use std::{collections::HashMap, fmt, sync::Arc};

use iceberg::{
    CatalogBuilder, Error, ErrorKind,
    io::{
        CLIENT_REGION, S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA,
        S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN,
        Storage, StorageConfig, StorageFactory,
    },
};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalog, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use rdl_common::Config;
use serde::{Deserialize, Serialize};

pub async fn connect_catalog(config: &Config) -> iceberg::Result<RestCatalog> {
    let props = HashMap::from([
        (
            REST_CATALOG_PROP_URI.to_owned(),
            format!(
                "{}/catalog",
                config.lakekeeper_url.as_str().trim_end_matches('/')
            ),
        ),
        (
            REST_CATALOG_PROP_WAREHOUSE.to_owned(),
            config.warehouse.clone(),
        ),
        (
            "header.X-Iceberg-Access-Delegation".to_owned(),
            "vended-credentials".to_owned(),
        ),
    ]);
    let (access, secret) = config.s3_credentials();
    let storage = RustFsStorage {
        endpoint: config.s3_endpoint.to_string(),
        fallback: Some((access.to_owned(), secret.to_owned())),
    };
    RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(storage))
        .load(&config.warehouse, props)
        .await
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
}
