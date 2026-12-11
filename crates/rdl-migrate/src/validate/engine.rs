//! The two read paths of `rdl migrate validate` (docs/MIGRATION.md D5):
//!
//! - source: `StaticTable::from_metadata_file` with a FileIO on the source storage
//!   (never through the metastore), served by iceberg-datafusion's
//!   `IcebergStaticTableProvider` in a separate DataFusion session;
//! - target: the `rdl sql` Lakekeeper catalog (`rdl_sql::connect_catalog` /
//!   `rdl_sql::connect`).

use std::{collections::BTreeMap, path::Path, sync::Arc};

use datafusion::{
    catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider},
    prelude::{SessionConfig, SessionContext},
};
use iceberg::{
    Catalog, TableIdent,
    io::{
        CLIENT_REGION, FileIO, FileIOBuilder, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA,
        S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION,
    },
    table::{StaticTable, Table},
};
use iceberg_datafusion::IcebergStaticTableProvider;
use iceberg_storage_opendal::OpenDalStorageFactory;
use rdl_common::Config;

use crate::{
    hdfs::{HdfsSource, HdfsStorageFactory},
    location::SchemeClass,
    store::{SourceCredentials, SourceS3Settings},
};

/// How to reach the source storage.
pub struct SourceAccess<'a> {
    pub s3: Option<&'a SourceS3Settings>,
    pub credentials: Option<&'a SourceCredentials>,
    pub hdfs_conf_dir: Option<&'a Path>,
    pub hdfs_source: Option<Arc<HdfsSource>>,
}

/// FileIO for reading a source table, chosen by the scheme of its metadata location.
///
/// This is the single place where source storages are wired in: S3 and its
/// `s3a://` / `s3n://` aliases use OpenDAL S3 (T28); `hdfs://` uses the read-only
/// `HdfsStorage` / `HdfsStorageFactory` backed by `hdfs-native` (T32).
pub fn source_file_io(location: &str, access: &SourceAccess<'_>) -> Result<FileIO, String> {
    match SchemeClass::of(location) {
        SchemeClass::S3 | SchemeClass::Alternative => {
            let s3 = access.s3.ok_or_else(|| {
                format!("{location}: plan has no S3 source settings (--source-s3-endpoint)")
            })?;
            let credentials = access.credentials.ok_or_else(|| {
                format!("{location}: S3 source credentials are missing from environment")
            })?;
            let mut builder = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }))
            .with_prop(S3_ENDPOINT, &s3.endpoint)
            .with_prop(S3_REGION, &s3.region)
            .with_prop(CLIENT_REGION, &s3.region)
            .with_prop(S3_PATH_STYLE_ACCESS, (!s3.virtual_host_style).to_string())
            .with_prop(S3_DISABLE_CONFIG_LOAD, "true")
            .with_prop(S3_DISABLE_EC2_METADATA, "true");
            for (key, value) in credentials.file_io_props() {
                builder = builder.with_prop(key, value);
            }
            Ok(builder.build())
        }
        SchemeClass::Hdfs => {
            let factory = match &access.hdfs_source {
                Some(source) => HdfsStorageFactory::from_source(Arc::clone(source)),
                None => HdfsStorageFactory::new(access.hdfs_conf_dir.map(Path::to_path_buf)),
            };
            Ok(FileIOBuilder::new(Arc::new(factory)).build())
        }
        SchemeClass::Unsupported(scheme) => {
            Err(format!("{location}: unsupported source scheme {scheme}"))
        }
    }
}

/// Open the source table at its planned metadata location, bypassing the metastore.
pub async fn open_source_table(
    location: &str,
    database: &str,
    name: &str,
    access: &SourceAccess<'_>,
) -> Result<Table, String> {
    let file_io = source_file_io(location, access)?;
    let ident = TableIdent::from_strs([database, name]).map_err(|error| error.to_string())?;
    StaticTable::from_metadata_file(location, ident, file_io)
        .await
        .map(StaticTable::into_table)
        .map_err(|error| format!("source: cannot open {location}: {error}"))
}

/// Load a target table through the `rdl sql` Lakekeeper catalog of `config`
/// (whose `warehouse` is the table's warehouse).
pub async fn load_target_table(
    config: &Config,
    namespace: &str,
    name: &str,
) -> Result<Table, String> {
    let catalog = rdl_sql::connect_catalog(config)
        .await
        .map_err(|error| format!("target: cannot connect to Lakekeeper: {error}"))?;
    let ident = TableIdent::from_strs([namespace, name]).map_err(|error| error.to_string())?;
    catalog
        .load_table(&ident)
        .await
        .map_err(|error| format!("target: cannot load {namespace}.{name}: {error}"))
}

/// `count(*)` of `table` at `snapshot_id`, deletes applied (DataFusion over
/// iceberg-rust's scan, the same path for both sides).
pub async fn count_rows(table: &Table, snapshot_id: i64) -> Result<u64, String> {
    let provider =
        IcebergStaticTableProvider::try_new_from_table_snapshot(table.clone(), snapshot_id)
            .await
            .map_err(|error| error.to_string())?;
    let ctx = SessionContext::new();
    let rows = ctx
        .read_table(Arc::new(provider))
        .map_err(|error| error.to_string())?
        .count()
        .await
        .map_err(|error| error.to_string())?;
    u64::try_from(rows).map_err(|error| error.to_string())
}

/// A table name in a session: catalog (warehouse), schema (namespace), table.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SessionName {
    pub warehouse: String,
    pub namespace: String,
    pub table: String,
}

fn session_config(default_warehouse: &str, default_namespace: &str) -> SessionConfig {
    // Same name resolution as `rdl sql` (rdl_sql::connect).
    SessionConfig::new()
        .with_create_default_catalog_and_schema(false)
        .with_default_catalog_and_schema(default_warehouse, default_namespace)
        .with_information_schema(true)
}

/// The source session: every source table under its target name, current snapshot,
/// with the same default catalog and schema as `rdl sql`.
pub async fn source_session(
    default_warehouse: &str,
    default_namespace: &str,
    tables: &[(SessionName, Table)],
) -> Result<SessionContext, String> {
    let ctx = SessionContext::new_with_config(session_config(default_warehouse, default_namespace));
    let mut catalogs: BTreeMap<String, BTreeMap<String, Vec<(String, Table)>>> = BTreeMap::new();
    catalogs
        .entry(default_warehouse.to_owned())
        .or_default()
        .entry(default_namespace.to_owned())
        .or_default();
    for (name, table) in tables {
        catalogs
            .entry(name.warehouse.clone())
            .or_default()
            .entry(name.namespace.clone())
            .or_default()
            .push((name.table.clone(), table.clone()));
    }
    for (warehouse, schemas) in catalogs {
        let catalog = MemoryCatalogProvider::new();
        for (namespace, tables) in schemas {
            let schema = MemorySchemaProvider::new();
            for (table, source) in tables {
                let provider = IcebergStaticTableProvider::try_new_from_table(source)
                    .await
                    .map_err(|error| format!("source: {table}: {error}"))?;
                schema
                    .register_table(table, Arc::new(provider))
                    .map_err(|error| error.to_string())?;
            }
            catalog
                .register_schema(&namespace, Arc::new(schema))
                .map_err(|error| error.to_string())?;
        }
        ctx.register_catalog(warehouse, Arc::new(catalog));
    }
    Ok(ctx)
}

/// The target session: `rdl sql`'s session for the default warehouse, plus the
/// catalogs of any other warehouse the plan writes to. `config_for` returns the
/// `rdl` configuration with `warehouse` (and the default namespace) set.
pub async fn target_session(
    default_warehouse: &str,
    warehouses: &[String],
    config_for: &(dyn Fn(&str) -> Result<Config, String> + Sync),
) -> Result<SessionContext, String> {
    let ctx = rdl_sql::connect(&config_for(default_warehouse)?)
        .await
        .map_err(|error| format!("target: {error}"))?;
    for warehouse in warehouses {
        if warehouse == default_warehouse {
            continue;
        }
        let other = rdl_sql::connect(&config_for(warehouse)?)
            .await
            .map_err(|error| format!("target: {error}"))?;
        let catalog = other
            .catalog(warehouse)
            .ok_or_else(|| format!("target: no catalog for warehouse {warehouse}"))?;
        ctx.register_catalog(warehouse.clone(), catalog);
    }
    Ok(ctx)
}
