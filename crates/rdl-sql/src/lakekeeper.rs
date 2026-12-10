use rdl_catalog::{LocalStorageMode, RestCatalog};
use rdl_common::Config;

pub async fn connect_catalog(config: &Config) -> iceberg::Result<RestCatalog> {
    rdl_catalog::connect_catalog(config, LocalStorageMode::VendedWithLocalRewrite).await
}
