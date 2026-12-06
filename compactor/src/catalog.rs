use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use clap::ValueEnum;
use iceberg_compaction_core::iceberg::io::{
    S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT,
    S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
};
use iceberg_compaction_core::iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use iceberg_compaction_core::iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalog, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;

use crate::glob::matches_any_pattern;

pub const DEFAULT_S3_ENDPOINT: &str = "http://rustfs:9000";
pub const DEFAULT_S3_REGION: &str = "us-east-1";

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum CredentialMode {
    /// Request STS temporary credentials from Lakekeeper (`X-Iceberg-Access-Delegation: vended-credentials`).
    Vended,
    /// Use static S3 credentials provided via environment/CLI (`X-Iceberg-Access-Delegation: client-managed`).
    ClientManaged,
}

#[derive(Clone, Debug)]
pub struct CatalogConfig {
    pub catalog_uri: String,
    pub warehouse: String,
    pub credential_mode: CredentialMode,
    pub s3_endpoint: Option<String>,
    pub s3_region: String,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
}

pub fn build_catalog_props(cfg: &CatalogConfig) -> Result<HashMap<String, String>> {
    ensure!(
        !cfg.catalog_uri.trim().is_empty(),
        "catalog URI must not be empty"
    );
    ensure!(
        !cfg.warehouse.trim().is_empty(),
        "warehouse must not be empty"
    );

    let mut props = HashMap::new();
    props.insert(
        REST_CATALOG_PROP_URI.to_owned(),
        cfg.catalog_uri.trim_end_matches('/').to_owned(),
    );
    props.insert(
        REST_CATALOG_PROP_WAREHOUSE.to_owned(),
        cfg.warehouse.clone(),
    );
    props.insert(S3_PATH_STYLE_ACCESS.to_owned(), "true".to_owned());
    props.insert(S3_DISABLE_CONFIG_LOAD.to_owned(), "true".to_owned());
    props.insert(S3_DISABLE_EC2_METADATA.to_owned(), "true".to_owned());
    props.insert(S3_REGION.to_owned(), cfg.s3_region.clone());

    match cfg.credential_mode {
        CredentialMode::Vended => {
            props.insert(
                "header.X-Iceberg-Access-Delegation".to_owned(),
                "vended-credentials".to_owned(),
            );
            if let Some(endpoint) = cfg
                .s3_endpoint
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
            {
                props.insert(S3_ENDPOINT.to_owned(), endpoint.to_owned());
            }
        }
        CredentialMode::ClientManaged => {
            let access = cfg
                .s3_access_key
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .context(
                    "RUSTFS_ACCESS_KEY / --s3-access-key is required in client-managed mode",
                )?;
            let secret = cfg
                .s3_secret_key
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .context(
                    "RUSTFS_SECRET_KEY / --s3-secret-key is required in client-managed mode",
                )?;
            let endpoint = cfg
                .s3_endpoint
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .unwrap_or(DEFAULT_S3_ENDPOINT);

            props.insert(
                "header.X-Iceberg-Access-Delegation".to_owned(),
                "client-managed".to_owned(),
            );
            props.insert(S3_ENDPOINT.to_owned(), endpoint.to_owned());
            props.insert(S3_ACCESS_KEY_ID.to_owned(), access.to_owned());
            props.insert(S3_SECRET_ACCESS_KEY.to_owned(), secret.to_owned());
        }
    }

    Ok(props)
}

pub async fn connect_rest_catalog(cfg: &CatalogConfig) -> Result<Arc<RestCatalog>> {
    let props = build_catalog_props(cfg)?;
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::s3()))
        .load(&cfg.warehouse, props)
        .await
        .with_context(|| {
            format!(
                "failed to connect to Iceberg REST catalog {} (warehouse '{}', credential_mode={:?})",
                cfg.catalog_uri, cfg.warehouse, cfg.credential_mode
            )
        })?;
    Ok(Arc::new(catalog))
}

pub fn parse_table_ident(raw: &str) -> Result<TableIdent> {
    let trimmed = raw.trim();
    let parts: Vec<&str> = trimmed.split('.').map(str::trim).collect();
    if parts.len() < 2 || parts.iter().any(|part| part.is_empty()) {
        bail!("table identifier '{raw}' must be in '<namespace>.<table>' format");
    }
    TableIdent::from_strs(parts)
        .with_context(|| format!("invalid Iceberg table identifier '{raw}'"))
}

pub fn format_table_ident(ident: &TableIdent) -> String {
    let mut parts: Vec<&str> = ident
        .namespace()
        .as_ref()
        .iter()
        .map(String::as_str)
        .collect();
    parts.push(ident.name());
    parts.join(".")
}

pub async fn discover_matching_tables(
    catalog: &dyn Catalog,
    pattern: &str,
) -> Result<Vec<TableIdent>> {
    let namespaces = collect_namespaces(catalog, None).await?;
    let mut matched = BTreeSet::new();
    for ns in namespaces {
        let tables = catalog
            .list_tables(&ns)
            .await
            .with_context(|| format!("failed to list tables in namespace '{ns}'"))?;
        for table in tables {
            let full_name = format_table_ident(&table);
            if matches_any_pattern(pattern, &full_name) {
                matched.insert(full_name);
            }
        }
    }
    matched
        .into_iter()
        .map(|name| parse_table_ident(&name))
        .collect()
}

fn collect_namespaces<'a>(
    catalog: &'a dyn Catalog,
    parent: Option<&'a NamespaceIdent>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<NamespaceIdent>>> + Send + 'a>> {
    Box::pin(async move {
        let direct = catalog
            .list_namespaces(parent)
            .await
            .context("failed to list Iceberg namespaces")?;
        let mut all = Vec::with_capacity(direct.len());
        for ns in direct {
            let children = collect_namespaces(catalog, Some(&ns))
                .await
                .unwrap_or_default();
            all.push(ns);
            all.extend(children);
        }
        Ok(all)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_formats_table_idents() {
        let ident = parse_table_ident("demo.orders_rw").unwrap();
        assert_eq!(format_table_ident(&ident), "demo.orders_rw");
        let nested = parse_table_ident("a.b.orders_rw").unwrap();
        assert_eq!(format_table_ident(&nested), "a.b.orders_rw");
        assert!(parse_table_ident("orders_rw").is_err());
        assert!(parse_table_ident("demo.").is_err());
        assert!(parse_table_ident(".orders_rw").is_err());
    }

    #[test]
    fn builds_vended_and_client_managed_props() {
        let vended = CatalogConfig {
            catalog_uri: "http://lakekeeper:8181/catalog/".into(),
            warehouse: "lake".into(),
            credential_mode: CredentialMode::Vended,
            s3_endpoint: None,
            s3_region: "us-east-1".into(),
            s3_access_key: Some("ignored-in-vended".into()),
            s3_secret_key: Some("ignored-in-vended".into()),
        };
        let props = build_catalog_props(&vended).unwrap();
        assert_eq!(
            props
                .get("header.X-Iceberg-Access-Delegation")
                .map(String::as_str),
            Some("vended-credentials")
        );
        assert!(!props.contains_key(S3_ACCESS_KEY_ID));
        assert!(!props.contains_key(S3_SECRET_ACCESS_KEY));
        assert!(!props.contains_key(S3_ENDPOINT));

        let client_managed = CatalogConfig {
            credential_mode: CredentialMode::ClientManaged,
            s3_endpoint: None,
            s3_access_key: Some("ak".into()),
            s3_secret_key: Some("sk".into()),
            ..vended
        };
        let props = build_catalog_props(&client_managed).unwrap();
        assert_eq!(
            props
                .get("header.X-Iceberg-Access-Delegation")
                .map(String::as_str),
            Some("client-managed")
        );
        assert_eq!(
            props.get(S3_ENDPOINT).map(String::as_str),
            Some(DEFAULT_S3_ENDPOINT)
        );
        assert_eq!(props.get(S3_ACCESS_KEY_ID).map(String::as_str), Some("ak"));
        assert_eq!(
            props.get(S3_SECRET_ACCESS_KEY).map(String::as_str),
            Some("sk")
        );
    }
}
