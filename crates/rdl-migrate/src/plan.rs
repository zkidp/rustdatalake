//! `rdl migrate plan`: classify every source table and record what `run` would do.
//!
//! Planning is read-only on both sides: it lists and reads the source catalog and
//! storage, and only issues GET/HEAD/list requests to RustFS and Lakekeeper.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    time::{SystemTime, UNIX_EPOCH},
};

use futures::{StreamExt, TryStreamExt, stream};
use iceberg::spec::TableMetadata;
use serde::{Deserialize, Serialize};

use crate::{
    error::{MigrateError, Result, StoreError},
    filter::Filters,
    hdfs::SourceHdfsSettings,
    inventory::{self, InventoryError, ObjectKind},
    location::{ObjectUri, SchemeClass},
    mapping::PathMapping,
    props,
    rewrite::{markers_match, position_delete},
    source::{SourceSpec, SourceTable, TableSource},
    store::{SourceS3Settings, SourceStore, TargetStore},
    target::{TargetCatalog, WarehouseInfo},
};

/// Version of the plan file layout.
pub const PLAN_FORMAT_VERSION: u32 = 1;
const HEAD_CONCURRENCY: usize = 16;

/// A `--map-prefix SRC=DST` rule (T31; docs/MIGRATION.md D8).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrefixMapping {
    pub source: String,
    pub target: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TableStatus {
    Ready,
    AlreadyMigrated,
    Resync,
    Blocked,
    SkippedNonIceberg,
    SkippedView,
    Filtered,
}

impl TableStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::AlreadyMigrated => "already-migrated",
            Self::Resync => "resync",
            Self::Blocked => "blocked",
            Self::SkippedNonIceberg => "skipped-non-iceberg",
            Self::SkippedView => "skipped-view",
            Self::Filtered => "filtered",
        }
    }

    /// Tables that `run` copies (and registers when needed).
    pub fn is_migratable(self) -> bool {
        matches!(self, Self::Ready | Self::AlreadyMigrated | Self::Resync)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Action {
    /// Byte copy to the same paths (identity mapping, or every path maps to itself).
    Copy,
    /// Path rewrite (T31): metadata, manifest lists, manifests and position deletes
    /// are rewritten, everything else is copied byte-for-byte to the mapped key.
    Rewrite,
}

/// Hive-level facts, reported for every table (and listed for non-Iceberg tables).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HiveInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_type_parameter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_format: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub serde: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
}

/// Where a table lands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetRef {
    pub bucket: String,
    pub warehouse: String,
    pub namespace: String,
    pub table: String,
}

/// One object to copy or rewrite. `bucket`/`key` are on the source; on the target
/// they are the same unless `target_path` is set (T31).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedObject {
    pub path: String,
    pub bucket: String,
    pub key: String,
    pub kind: ObjectKind,
    pub size: u64,
    /// Mapped path on the target, when it differs from `path` (T31).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_path: Option<String>,
    /// Rewritten rather than copied byte-for-byte (T31).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rewrite: bool,
    /// A position delete file (rewritten when the table is).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub position_delete: bool,
}

impl PlannedObject {
    /// The path of this object on the target.
    pub fn target_location(&self) -> &str {
        self.target_path.as_deref().unwrap_or(&self.path)
    }

    /// Target bucket and key.
    pub fn target_bucket_key(&self) -> (String, String) {
        match self.target_path.as_deref().and_then(ObjectUri::parse) {
            Some(uri) => (uri.authority, uri.key),
            None => (self.bucket.clone(), self.key.clone()),
        }
    }

    /// Execution phase of a rewritten table (MIGRATION.md "run 的执行顺序"): byte
    /// copies, position deletes, manifests, manifest lists, previous metadata, current
    /// metadata.json. Byte-copy tables use [`ObjectKind::phase`].
    pub fn rewrite_phase(&self) -> u8 {
        if !self.rewrite {
            return 0;
        }
        match self.kind {
            ObjectKind::DeleteFile | ObjectKind::DataFile => 1,
            ObjectKind::Manifest => 2,
            ObjectKind::ManifestList => 3,
            ObjectKind::Statistics | ObjectKind::PartitionStatistics => 0,
            ObjectKind::PreviousMetadata => 4,
            ObjectKind::CurrentMetadata => 5,
        }
    }
}

/// A target object with the same key but different content.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectConflict {
    pub path: String,
    pub source_size: u64,
    pub target_size: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub checksum_mismatch: bool,
    /// Target path, when it differs from `path` (T31).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_path: Option<String>,
    /// A rewritten object's key is taken by an object this tool did not write for
    /// this table (missing or different D6 markers).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub foreign_object: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablePlan {
    pub database: String,
    pub table: String,
    pub status: TableStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<Action>,
    pub hive: HiveInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_metadata_location: Option<String>,
    /// The metadata location after mapping (equal to the source under identity mapping).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mapped_metadata_location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<TargetRef>,
    /// Current `metadata-location` of the existing target table, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_metadata_location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_version: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_snapshot_id: Option<i64>,
    #[serde(default)]
    pub snapshot_count: usize,
    #[serde(default)]
    pub object_count: usize,
    #[serde(default)]
    pub total_bytes: u64,
    /// Objects not yet on the target (at planning time).
    #[serde(default)]
    pub objects_to_copy: usize,
    #[serde(default)]
    pub bytes_to_copy: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub objects: Vec<PlannedObject>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts: Vec<ObjectConflict>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing_objects: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Some path uses `s3a://` or `s3n://` (migratable only with --allow-alternative-schemes).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub alternative_scheme: bool,
    /// Rewrite tables (T31): objects to rewrite and to copy byte-for-byte.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rewrite_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verbatim_count: Option<usize>,
    /// Rewrite tables: objects to rewrite that are not on the target yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objects_to_rewrite: Option<usize>,
    /// Rewrite tables: bytes read from position delete files to check the `row`
    /// column (footers, plus whole files that have the column).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_delete_bytes_read: Option<u64>,
}

impl TablePlan {
    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }

    fn new(table: &SourceTable, status: TableStatus) -> Self {
        Self {
            database: table.database.clone(),
            table: table.name.clone(),
            status,
            reason: None,
            action: None,
            hive: HiveInfo {
                table_type: table.hive_table_type.clone(),
                table_type_parameter: table.iceberg_table_type().map(str::to_owned),
                input_format: table.input_format.clone(),
                serde: table.serde_lib.clone(),
                location: table.location.clone(),
            },
            source_metadata_location: table.metadata_location().map(str::to_owned),
            mapped_metadata_location: None,
            target: None,
            target_metadata_location: None,
            table_uuid: None,
            format_version: None,
            current_snapshot_id: None,
            snapshot_count: 0,
            object_count: 0,
            total_bytes: 0,
            objects_to_copy: 0,
            bytes_to_copy: 0,
            objects: Vec::new(),
            conflicts: Vec::new(),
            missing_objects: Vec::new(),
            warnings: Vec::new(),
            alternative_scheme: false,
            rewrite_count: None,
            verbatim_count: None,
            objects_to_rewrite: None,
            position_delete_bytes_read: None,
        }
    }

    fn block(mut self, reason: impl Into<String>) -> Self {
        self.status = TableStatus::Blocked;
        self.reason = Some(reason.into());
        self
    }
}

/// A warehouse storage-profile change that `run` applies idempotently.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct WarehouseSetting {
    pub warehouse: String,
    /// Set `allow-alternative-protocols: true` (accept `s3a://` / `s3n://`).
    pub allow_alternative_protocols: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceRef {
    pub warehouse: String,
    pub namespace: String,
}

/// Target resources that do not exist yet and that `run` will create.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetResources {
    pub buckets: Vec<String>,
    pub warehouses: Vec<String>,
    pub namespaces: Vec<NamespaceRef>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    /// Table count per status.
    pub tables: BTreeMap<String, usize>,
    /// Blocked table count per reason code.
    pub blocked_reasons: BTreeMap<String, usize>,
    /// Objects and bytes of the migratable tables.
    pub objects: usize,
    pub bytes: u64,
    pub objects_to_copy: usize,
    pub bytes_to_copy: u64,
    /// Objects of the migratable tables that are rewritten (T31), and of those the
    /// ones not on the target yet.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub rewrite_objects: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub objects_to_rewrite: usize,
    /// Bytes read from position delete files for the `row` column check (T31).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub position_delete_bytes_read: u64,
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub format_version: u32,
    pub rdl_version: String,
    pub created_at_unix_ms: u64,
    pub source: SourceSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_s3: Option<SourceS3Settings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_hdfs: Option<SourceHdfsSettings>,
    pub filters: Filters,
    pub namespace_map: BTreeMap<String, String>,
    /// Path mappings (T31); empty means identity mapping.
    pub mappings: Vec<PrefixMapping>,
    /// Planned with --allow-alternative-schemes (T28).
    #[serde(default)]
    pub allow_alternative_schemes: bool,
    /// Warehouse storage settings `run` changes (T28), e.g.
    /// `allow-alternative-protocols: true` for `s3a://` tables.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warehouse_settings: Vec<WarehouseSetting>,
    pub create: TargetResources,
    pub summary: Summary,
    pub tables: Vec<TablePlan>,
}

impl Plan {
    pub fn from_json(bytes: &[u8]) -> std::result::Result<Self, String> {
        let value: serde_json::Value =
            serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        let version = value["format_version"].as_u64();
        if version != Some(u64::from(PLAN_FORMAT_VERSION)) {
            return Err(format!(
                "unsupported plan format_version {version:?} (expected {PLAN_FORMAT_VERSION})"
            ));
        }
        let plan: Self = serde_json::from_value(value).map_err(|error| error.to_string())?;
        let arguments: Vec<String> = plan
            .mappings
            .iter()
            .map(|rule| format!("{}={}", rule.source, rule.target))
            .collect();
        crate::mapping::parse_map_prefixes(&arguments)?;
        Ok(plan)
    }
}

/// Inputs of a plan besides the sources.
#[derive(Clone, Debug)]
pub struct PlanOptions {
    pub source: SourceSpec,
    pub source_s3: Option<SourceS3Settings>,
    pub source_hdfs: Option<SourceHdfsSettings>,
    pub filters: Filters,
    pub namespace_map: BTreeMap<String, String>,
    /// Accept `s3a://` / `s3n://` tables (T28).
    pub allow_alternative_schemes: bool,
    /// `--map-prefix` rules (T31); empty means identity mapping.
    pub mappings: Vec<PrefixMapping>,
}

/// Everything planning and running talk to.
pub struct Context<'a> {
    pub source: &'a TableSource,
    pub store: &'a dyn SourceStore,
    pub target_store: &'a dyn TargetStore,
    pub catalog: &'a dyn TargetCatalog,
}

/// The state of the target for one table (design D7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetState {
    /// No table with this name or UUID.
    Absent,
    /// Same UUID, `metadata-location` equals the mapped source location.
    AlreadyMigrated,
    /// Same UUID, target is an older version of the source.
    Resync { current: String },
    /// Same UUID, target is not an ancestor of the source.
    Diverged { current: Option<String> },
    /// Same name, different UUID.
    NameConflict { uuid: String },
    /// Same UUID held by another name.
    UuidConflict,
}

/// Decide the target state of a table (read-only).
pub async fn evaluate_target(
    catalog: &dyn TargetCatalog,
    warehouse: Option<&WarehouseInfo>,
    namespace: &str,
    name: &str,
    uuid: &str,
    mapped_location: &str,
    metadata_log: &[String],
) -> Result<TargetState> {
    let Some(warehouse) = warehouse else {
        return Ok(TargetState::Absent);
    };
    let uuid = uuid.to_ascii_lowercase();
    if let Some(table) = catalog.load_table(&warehouse.id, namespace, name).await? {
        if table.uuid != uuid {
            return Ok(TargetState::NameConflict { uuid: table.uuid });
        }
        return Ok(match table.metadata_location {
            Some(current) if current == mapped_location => TargetState::AlreadyMigrated,
            Some(current) if metadata_log.contains(&current) => TargetState::Resync { current },
            current => TargetState::Diverged { current },
        });
    }
    let taken = catalog
        .list_tables(&warehouse.id)
        .await?
        .iter()
        .any(|table| table.uuid == uuid);
    Ok(if taken {
        TargetState::UuidConflict
    } else {
        TargetState::Absent
    })
}

/// Mapped metadata-log locations of `metadata` (D7); entries no rule covers are left out.
pub fn mapped_metadata_log(metadata: &TableMetadata, mapping: &PathMapping) -> Vec<String> {
    metadata
        .metadata_log()
        .iter()
        .filter_map(|entry| mapping.map(&entry.metadata_file))
        .collect()
}

pub fn format_version_number(metadata: &TableMetadata) -> u8 {
    metadata.format_version() as u8
}

/// Whether the table uses Iceberg table encryption.
pub fn is_encrypted(metadata: &TableMetadata) -> bool {
    metadata.encryption_keys_iter().len() > 0
        || metadata
            .properties()
            .keys()
            .any(|key| key.starts_with("encryption."))
}

/// What the source catalog alone says about a table.
pub(crate) enum SourceClass {
    SkippedView,
    SkippedNonIceberg,
    Blocked(String),
    Iceberg(String),
}

pub(crate) fn classify_source(
    table: &SourceTable,
    allow_alternative: bool,
    mapping: &PathMapping,
) -> SourceClass {
    if table.is_view() {
        return SourceClass::SkippedView;
    }
    if !table.is_iceberg() {
        return SourceClass::SkippedNonIceberg;
    }
    let Some(location) = table.metadata_location() else {
        return SourceClass::Blocked("source-unreadable:no-metadata-location".into());
    };
    let class = SchemeClass::of(location);
    if mapping.is_identity() {
        // T32: hdfs:// tables are really read and enumerated before being
        // classified as `rewrite-required` when no --map-prefix is given.
        if class == SchemeClass::Hdfs {
            return SourceClass::Iceberg(location.to_owned());
        }
        return match class.blocked_reason_allowing(allow_alternative) {
            Some(reason) => SourceClass::Blocked(reason),
            None => SourceClass::Iceberg(location.to_owned()),
        };
    }
    // With --map-prefix every path must be under some SRC (D8); covered s3a/s3n
    // paths become s3:// on the target, so `alt-scheme` does not apply to them.
    match class {
        SchemeClass::Unsupported(_) => SourceClass::Blocked(
            class
                .blocked_reason()
                .unwrap_or_else(|| "unsupported-scheme:none".into()),
        ),
        _ if !mapping.covers(location) => SourceClass::Blocked("unmapped-path".into()),
        _ => SourceClass::Iceberg(location.to_owned()),
    }
}

/// Cached read-only views of the target during planning.
#[derive(Default)]
pub(crate) struct TargetCache {
    warehouses: HashMap<String, Option<WarehouseInfo>>,
    buckets: HashMap<String, bool>,
    namespaces: HashMap<(String, String), bool>,
}

impl TargetCache {
    pub(crate) async fn warehouse(
        &mut self,
        catalog: &dyn TargetCatalog,
        name: &str,
    ) -> Result<Option<WarehouseInfo>> {
        if let Some(info) = self.warehouses.get(name) {
            return Ok(info.clone());
        }
        let info = catalog.warehouse(name).await?;
        self.warehouses.insert(name.to_owned(), info.clone());
        Ok(info)
    }

    /// Record which of the bucket, warehouse and namespace would have to be created.
    pub(crate) async fn note_resources(
        &mut self,
        ctx: &Context<'_>,
        target: &TargetRef,
        create: &mut TargetResources,
    ) -> Result<()> {
        let bucket_exists = match self.buckets.get(&target.bucket) {
            Some(exists) => *exists,
            None => {
                let exists = ctx
                    .target_store
                    .bucket_exists(&target.bucket)
                    .await
                    .map_err(|error| MigrateError::Target(format!("{}: {error}", target.bucket)))?;
                self.buckets.insert(target.bucket.clone(), exists);
                exists
            }
        };
        if !bucket_exists && !create.buckets.contains(&target.bucket) {
            create.buckets.push(target.bucket.clone());
        }
        let warehouse = self.warehouse(ctx.catalog, &target.warehouse).await?;
        if warehouse.is_none() && !create.warehouses.contains(&target.warehouse) {
            create.warehouses.push(target.warehouse.clone());
        }
        let key = (target.warehouse.clone(), target.namespace.clone());
        let namespace_exists = match (&warehouse, self.namespaces.get(&key)) {
            (None, _) => false,
            (Some(_), Some(exists)) => *exists,
            (Some(info), None) => {
                let exists = ctx
                    .catalog
                    .namespace_exists(&info.id, &target.namespace)
                    .await?;
                self.namespaces.insert(key, exists);
                exists
            }
        };
        let namespace = NamespaceRef {
            warehouse: target.warehouse.clone(),
            namespace: target.namespace.clone(),
        };
        if !namespace_exists && !create.namespaces.contains(&namespace) {
            create.namespaces.push(namespace);
        }
        Ok(())
    }
}

/// Build a plan. Read-only on the source and the target.
pub async fn build_plan(ctx: &Context<'_>, options: PlanOptions) -> Result<Plan> {
    let mapping = PathMapping::new(&options.mappings);
    let mut cache = TargetCache::default();
    let mut create = TargetResources::default();
    let mut warehouse_settings = Vec::new();
    let mut tables = Vec::new();
    for (database, name) in ctx.source.names().await? {
        let qualified = format!("{database}.{name}");
        if !options.filters.selects(&qualified) {
            let table = SourceTable {
                database,
                name,
                ..SourceTable::default()
            };
            tables.push(TablePlan::new(&table, TableStatus::Filtered));
            continue;
        }
        let Some(table) = ctx.source.table(&database, &name).await? else {
            // Dropped between listing and lookup: nothing to migrate.
            continue;
        };
        let plan = plan_table(ctx, &mut cache, &options, &mapping, &table).await?;
        if plan.status.is_migratable()
            && let Some(target) = &plan.target
        {
            cache.note_resources(ctx, target, &mut create).await?;
            if plan.alternative_scheme {
                let enabled = cache
                    .warehouse(ctx.catalog, &target.warehouse)
                    .await?
                    .is_some_and(|info| info.allow_alternative_protocols);
                if !enabled
                    && !warehouse_settings
                        .iter()
                        .any(|setting: &WarehouseSetting| setting.warehouse == target.warehouse)
                {
                    warehouse_settings.push(WarehouseSetting {
                        warehouse: target.warehouse.clone(),
                        allow_alternative_protocols: true,
                    });
                }
            }
        }
        tables.push(plan);
    }

    let mut summary = Summary::default();
    for table in &tables {
        *summary
            .tables
            .entry(table.status.as_str().to_owned())
            .or_default() += 1;
        if let Some(reason) = &table.reason {
            *summary.blocked_reasons.entry(reason.clone()).or_default() += 1;
        }
        if table.status.is_migratable() {
            summary.objects += table.object_count;
            summary.bytes += table.total_bytes;
            summary.objects_to_copy += table.objects_to_copy;
            summary.bytes_to_copy += table.bytes_to_copy;
            summary.rewrite_objects += table.rewrite_count.unwrap_or(0);
            summary.objects_to_rewrite += table.objects_to_rewrite.unwrap_or(0);
            summary.position_delete_bytes_read += table.position_delete_bytes_read.unwrap_or(0);
        }
    }

    Ok(Plan {
        format_version: PLAN_FORMAT_VERSION,
        rdl_version: env!("CARGO_PKG_VERSION").to_owned(),
        created_at_unix_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0),
        source: options.source,
        source_s3: options.source_s3,
        source_hdfs: options.source_hdfs,
        filters: options.filters,
        namespace_map: options.namespace_map,
        mappings: options.mappings,
        allow_alternative_schemes: options.allow_alternative_schemes,
        warehouse_settings,
        create,
        summary,
        tables,
    })
}

fn unreadable(error: InventoryError) -> std::result::Result<String, MigrateError> {
    match error {
        InventoryError::Scheme(class) => Ok(class
            .blocked_reason()
            .unwrap_or_else(|| "source-unreadable:scheme".into())),
        InventoryError::Unavailable(detail) => Err(MigrateError::Source(detail)),
        InventoryError::Unreadable(detail) => Ok(format!("source-unreadable:{detail}")),
    }
}

async fn plan_table(
    ctx: &Context<'_>,
    cache: &mut TargetCache,
    options: &PlanOptions,
    mapping: &PathMapping,
    table: &SourceTable,
) -> Result<TablePlan> {
    let allow_alternative = options.allow_alternative_schemes;
    let identity = mapping.is_identity();
    let metadata_location = match classify_source(table, allow_alternative, mapping) {
        SourceClass::SkippedView => return Ok(TablePlan::new(table, TableStatus::SkippedView)),
        SourceClass::SkippedNonIceberg => {
            return Ok(TablePlan::new(table, TableStatus::SkippedNonIceberg));
        }
        SourceClass::Blocked(reason) => {
            let mut plan = TablePlan::new(table, TableStatus::Blocked);
            plan.action = Some(Action::Copy);
            return Ok(plan.block(reason));
        }
        SourceClass::Iceberg(location) => location,
    };
    let mut plan = TablePlan::new(table, TableStatus::Ready);
    plan.action = Some(Action::Copy);
    plan.mapped_metadata_location = mapping.map(&metadata_location);

    let metadata = match inventory::read_metadata(ctx.store, &metadata_location).await {
        Ok(metadata) => metadata,
        Err(error) => return Ok(plan.block(unreadable(error)?)),
    };
    plan.table_uuid = Some(metadata.uuid().to_string());
    plan.format_version = Some(format_version_number(&metadata));
    plan.current_snapshot_id = metadata.current_snapshot_id();
    plan.snapshot_count = metadata.snapshots().len();

    if is_encrypted(&metadata) {
        return Ok(plan.block("encrypted"));
    }
    if let Some(key) = props::first_rejected(metadata.properties().keys()) {
        return Ok(plan.block(format!("unsupported-property:{key}")));
    }

    let (files, tombstones) = match inventory::enumerate_with_tombstones(
        ctx.store,
        &metadata_location,
        &metadata,
    )
    .await
    {
        Ok(enumerated) => enumerated,
        Err(error) => return Ok(plan.block(unreadable(error)?)),
    };
    let referenced = || {
        files
            .iter()
            .map(|file| file.path.as_str())
            .chain([metadata.location(), metadata_location.as_str()])
    };
    let worst = SchemeClass::worst(referenced());
    let rewrite = if identity {
        if let Some(reason) = worst.blocked_reason_allowing(allow_alternative) {
            return Ok(plan.block(reason));
        }
        plan.alternative_scheme = worst == SchemeClass::Alternative;
        false
    } else {
        // D8: every referenced path must be under some SRC.
        if let SchemeClass::Unsupported(_) = worst {
            return Ok(plan.block(
                worst
                    .blocked_reason()
                    .unwrap_or_else(|| "unsupported-scheme:none".into()),
            ));
        }
        // DELETED entries are not copied, but the rewritten manifest maps them too.
        if referenced().any(|path| !mapping.covers(path))
            || tombstones.iter().any(|path| !mapping.covers(path))
        {
            return Ok(plan.block("unmapped-path"));
        }
        referenced().any(|path| mapping.map(path).as_deref() != Some(path))
    };
    if rewrite {
        plan.action = Some(Action::Rewrite);
    }

    let mut buckets = BTreeSet::new();
    let mut parsed = Vec::with_capacity(files.len());
    for file in files {
        let Some(uri) = ObjectUri::parse(&file.path) else {
            return Ok(plan.block("unsupported-scheme:none"));
        };
        let target_path = mapping
            .map(&file.path)
            .filter(|mapped| *mapped != file.path);
        let target = match &target_path {
            Some(mapped) => match ObjectUri::parse(mapped) {
                Some(target) => target,
                None => return Ok(plan.block("unsupported-scheme:none")),
            },
            None => uri.clone(),
        };
        buckets.insert(target.authority.clone());
        parsed.push((file, uri, target_path));
    }
    if let Some(location) = mapping
        .map(metadata.location())
        .as_deref()
        .and_then(ObjectUri::parse)
    {
        buckets.insert(location.authority);
    }
    if buckets.len() != 1 {
        return Ok(plan.block("multi-bucket"));
    }
    let Some(bucket) = buckets.into_iter().next() else {
        return Ok(plan.block("multi-bucket"));
    };
    if rewrite && metadata.format_version() == iceberg::spec::FormatVersion::V3 {
        return Ok(plan.block("rewrite-unsupported:format-v3"));
    }

    let namespace = options
        .namespace_map
        .get(&table.database)
        .cloned()
        .unwrap_or_else(|| table.database.clone());
    let target = TargetRef {
        warehouse: ctx.catalog.warehouse_name_for(&bucket),
        bucket,
        namespace,
        table: table.name.clone(),
    };
    plan.target = Some(target.clone());

    let warehouse = cache.warehouse(ctx.catalog, &target.warehouse).await?;
    let allowed = warehouse.as_ref().map_or_else(
        || crate::target::DEFAULT_ALLOWED_FORMAT_VERSIONS.to_vec(),
        |info| info.allowed_format_versions.clone(),
    );
    if !allowed.contains(&format_version_number(&metadata)) {
        return Ok(plan.block("format-version"));
    }

    let Some(mapped_location) = plan.mapped_metadata_location.clone() else {
        return Ok(plan.block("unmapped-path"));
    };
    match evaluate_target(
        ctx.catalog,
        warehouse.as_ref(),
        &target.namespace,
        &target.table,
        &metadata.uuid().to_string(),
        &mapped_location,
        &mapped_metadata_log(&metadata, mapping),
    )
    .await?
    {
        TargetState::Absent => {}
        TargetState::AlreadyMigrated => {
            plan.status = TableStatus::AlreadyMigrated;
            plan.target_metadata_location = Some(mapped_location.clone());
        }
        TargetState::Resync { current } => {
            plan.status = TableStatus::Resync;
            plan.target_metadata_location = Some(current);
        }
        TargetState::Diverged { current } => {
            plan.target_metadata_location = current;
            return Ok(plan.block("diverged"));
        }
        TargetState::NameConflict { .. } => return Ok(plan.block("name-conflict")),
        TargetState::UuidConflict => return Ok(plan.block("uuid-conflict")),
    }

    // Source existence and sizes.
    type Head = (
        inventory::ReachableFile,
        ObjectUri,
        Option<String>,
        Option<u64>,
    );
    let head_results: std::result::Result<Vec<Head>, (String, StoreError)> = stream::iter(parsed)
        .map(|(file, uri, target_path)| async move {
            match ctx.store.head_uri(&uri).await {
                Ok(meta) => Ok((file, uri, target_path, meta.map(|meta| meta.size))),
                Err(StoreError::NotFound) => Ok((file, uri, target_path, None)),
                Err(error) => Err((file.path, error)),
            }
        })
        .buffer_unordered(HEAD_CONCURRENCY)
        .try_collect()
        .await;
    let heads = match head_results {
        Ok(heads) => heads,
        Err((_, StoreError::HdfsAuth(detail))) => {
            return Ok(plan.block(format!("source-unreadable:hdfs-auth: {detail}")));
        }
        Err((_, StoreError::Unavailable(detail))) => return Err(MigrateError::Source(detail)),
        Err((path, error)) => return Err(MigrateError::Source(format!("{path}: {error}"))),
    };
    let mut objects = Vec::with_capacity(heads.len());
    for (file, uri, target_path, size) in heads {
        match size {
            Some(size) => {
                let rewritten = rewrite
                    && match file.kind {
                        ObjectKind::DeleteFile => file.position_delete,
                        ObjectKind::Manifest
                        | ObjectKind::ManifestList
                        | ObjectKind::PreviousMetadata
                        | ObjectKind::CurrentMetadata => true,
                        _ => false,
                    };
                objects.push(PlannedObject {
                    path: file.path,
                    bucket: uri.authority,
                    key: uri.key,
                    kind: file.kind,
                    size,
                    target_path,
                    rewrite: rewritten,
                    // Recorded only for rewrite tables, so identity plans stay as in T27.
                    position_delete: rewrite && file.position_delete,
                })
            }
            None if file.kind.best_effort() => plan
                .warnings
                .push(format!("previous metadata file missing: {}", file.path)),
            None => plan.missing_objects.push(file.path),
        }
    }
    if rewrite {
        objects.sort_by(|a, b| {
            (a.rewrite_phase(), a.kind.phase(), &a.path).cmp(&(
                b.rewrite_phase(),
                b.kind.phase(),
                &b.path,
            ))
        });
    } else {
        objects.sort_by(|a, b| (a.kind.phase(), &a.path).cmp(&(b.kind.phase(), &b.path)));
    }
    plan.object_count = objects.len();
    plan.total_bytes = objects.iter().map(|object| object.size).sum();
    plan.missing_objects.sort();
    if !plan.missing_objects.is_empty() {
        plan.objects = objects;
        return Ok(plan.block("missing-source-object"));
    }

    if rewrite {
        plan.rewrite_count = Some(objects.iter().filter(|object| object.rewrite).count());
        plan.verbatim_count = Some(objects.iter().filter(|object| !object.rewrite).count());
        // D8 point 4: position deletes with `row` data cannot be rewritten.
        let check_results: std::result::Result<
            Vec<position_delete::RowCheck>,
            (String, StoreError),
        > = stream::iter(
            objects
                .iter()
                .filter(|object| object.rewrite && object.position_delete),
        )
        .map(|object| async move {
            position_delete::check_row_data(ctx.store, &object.path, object.size)
                .await
                .map_err(|error| (object.path.clone(), error))
        })
        .buffer_unordered(HEAD_CONCURRENCY)
        .try_collect()
        .await;
        let checks = match check_results {
            Ok(checks) => checks,
            Err((_, StoreError::HdfsAuth(detail))) => {
                plan.objects = objects;
                return Ok(plan.block(format!("source-unreadable:hdfs-auth: {detail}")));
            }
            Err((_, StoreError::Unavailable(detail))) => return Err(MigrateError::Source(detail)),
            Err((path, error)) => return Err(MigrateError::Source(format!("{path}: {error}"))),
        };
        plan.position_delete_bytes_read = Some(checks.iter().map(|check| check.bytes_read).sum());
        if checks.iter().any(|check| check.has_row_data) {
            plan.objects = objects;
            return Ok(plan.block("rewrite-unsupported:pos-delete-row-data"));
        }
    }

    // Target objects with the same key (D6).
    let uuid = metadata.uuid().to_string();
    let target_heads: Vec<(usize, Option<crate::store::ObjectMeta>)> =
        stream::iter(objects.iter().enumerate())
            .map(|(index, object)| async move {
                let (bucket, key) = object.target_bucket_key();
                ctx.target_store
                    .head(&bucket, &key)
                    .await
                    .map(|meta| (index, meta))
                    .map_err(|error| format!("{}: {error}", object.target_location()))
            })
            .buffer_unordered(HEAD_CONCURRENCY)
            .try_collect()
            .await
            .map_err(MigrateError::Target)?;
    let mut to_rewrite = 0;
    for (index, existing) in target_heads {
        let object = &objects[index];
        let conflict = |target_size: u64, foreign_object: bool| ObjectConflict {
            path: object.path.clone(),
            source_size: object.size,
            target_size,
            checksum_mismatch: false,
            target_path: object.target_path.clone(),
            foreign_object,
        };
        match existing {
            None if object.rewrite => to_rewrite += 1,
            None => {
                plan.objects_to_copy += 1;
                plan.bytes_to_copy += object.size;
            }
            Some(meta) if object.rewrite => {
                if !markers_match(&meta.metadata, &object.path, &uuid) {
                    plan.conflicts.push(conflict(meta.size, true));
                }
            }
            Some(meta) if meta.size != object.size => {
                plan.conflicts.push(conflict(meta.size, false))
            }
            Some(_) => {}
        }
    }
    if rewrite {
        plan.objects_to_rewrite = Some(to_rewrite);
    }
    plan.conflicts.sort_by(|a, b| a.path.cmp(&b.path));
    plan.objects = objects;
    if !plan.conflicts.is_empty() {
        return Ok(plan.block("target-object-conflict"));
    }
    Ok(plan)
}
