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
    inventory::{self, InventoryError, ObjectKind},
    location::{ObjectUri, SchemeClass},
    props,
    source::{SourceSpec, SourceTable, TableSource},
    store::{SourceS3Settings, SourceStore, TargetStore},
    target::{TargetCatalog, WarehouseInfo},
};

/// Version of the plan file layout.
pub const PLAN_FORMAT_VERSION: u32 = 1;
const HEAD_CONCURRENCY: usize = 16;

/// A `--map-prefix SRC=DST` rule (T31). Always empty in T27: identity mapping.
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
    /// Identity-mapped byte copy (T31 adds `rewrite`).
    Copy,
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

/// One object to copy. `bucket`/`key` are on both sides (identity mapping).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedObject {
    pub path: String,
    pub bucket: String,
    pub key: String,
    pub kind: ObjectKind,
    pub size: u64,
}

/// A target object with the same key but different content.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectConflict {
    pub path: String,
    pub source_size: u64,
    pub target_size: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub checksum_mismatch: bool,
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
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub format_version: u32,
    pub rdl_version: String,
    pub created_at_unix_ms: u64,
    pub source: SourceSpec,
    pub source_s3: SourceS3Settings,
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
        if !plan.mappings.is_empty() {
            return Err("path mappings are not supported by this version (T31)".into());
        }
        Ok(plan)
    }
}

/// Inputs of a plan besides the sources.
#[derive(Clone, Debug)]
pub struct PlanOptions {
    pub source: SourceSpec,
    pub source_s3: SourceS3Settings,
    pub filters: Filters,
    pub namespace_map: BTreeMap<String, String>,
    /// Accept `s3a://` / `s3n://` tables (T28).
    pub allow_alternative_schemes: bool,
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

/// Mapped metadata-log locations of `metadata` (identity mapping in T27).
pub fn mapped_metadata_log(metadata: &TableMetadata) -> Vec<String> {
    metadata
        .metadata_log()
        .iter()
        .map(|entry| entry.metadata_file.clone())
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

pub(crate) fn classify_source(table: &SourceTable, allow_alternative: bool) -> SourceClass {
    if table.is_view() {
        return SourceClass::SkippedView;
    }
    if !table.is_iceberg() {
        return SourceClass::SkippedNonIceberg;
    }
    let Some(location) = table.metadata_location() else {
        return SourceClass::Blocked("source-unreadable:no-metadata-location".into());
    };
    match SchemeClass::of(location).blocked_reason_allowing(allow_alternative) {
        Some(reason) => SourceClass::Blocked(reason),
        None => SourceClass::Iceberg(location.to_owned()),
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
        let plan = plan_table(ctx, &mut cache, &options, &table).await?;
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
        filters: options.filters,
        namespace_map: options.namespace_map,
        mappings: Vec::new(),
        allow_alternative_schemes: options.allow_alternative_schemes,
        warehouse_settings,
        create,
        summary,
        tables,
    })
}

fn unreadable(error: InventoryError) -> String {
    match error {
        InventoryError::Scheme(class) => class
            .blocked_reason()
            .unwrap_or_else(|| "source-unreadable:scheme".into()),
        InventoryError::Unreadable(detail) => format!("source-unreadable:{detail}"),
    }
}

async fn plan_table(
    ctx: &Context<'_>,
    cache: &mut TargetCache,
    options: &PlanOptions,
    table: &SourceTable,
) -> Result<TablePlan> {
    let allow_alternative = options.allow_alternative_schemes;
    let metadata_location = match classify_source(table, allow_alternative) {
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
    plan.mapped_metadata_location = Some(metadata_location.clone());

    let metadata = match inventory::read_metadata(ctx.store, &metadata_location).await {
        Ok(metadata) => metadata,
        Err(error) => return Ok(plan.block(unreadable(error))),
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
    if let Some(reason) =
        SchemeClass::of(metadata.location()).blocked_reason_allowing(allow_alternative)
    {
        return Ok(plan.block(reason));
    }

    let files = match inventory::enumerate(ctx.store, &metadata_location, &metadata).await {
        Ok(files) => files,
        Err(error) => return Ok(plan.block(unreadable(error))),
    };
    let worst = SchemeClass::worst(
        files
            .iter()
            .map(|file| file.path.as_str())
            .chain([metadata.location(), metadata_location.as_str()]),
    );
    if let Some(reason) = worst.blocked_reason_allowing(allow_alternative) {
        return Ok(plan.block(reason));
    }
    plan.alternative_scheme = worst == SchemeClass::Alternative;
    let mut buckets = BTreeSet::new();
    let mut parsed = Vec::with_capacity(files.len());
    for file in files {
        let Some(uri) = ObjectUri::parse(&file.path) else {
            return Ok(plan.block("unsupported-scheme:none"));
        };
        buckets.insert(uri.authority.clone());
        parsed.push((file, uri));
    }
    if let Some(location) = ObjectUri::parse(metadata.location()) {
        buckets.insert(location.authority);
    }
    if buckets.len() != 1 {
        return Ok(plan.block("multi-bucket"));
    }
    let Some(bucket) = buckets.into_iter().next() else {
        return Ok(plan.block("multi-bucket"));
    };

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

    match evaluate_target(
        ctx.catalog,
        warehouse.as_ref(),
        &target.namespace,
        &target.table,
        &metadata.uuid().to_string(),
        &metadata_location,
        &mapped_metadata_log(&metadata),
    )
    .await?
    {
        TargetState::Absent => {}
        TargetState::AlreadyMigrated => {
            plan.status = TableStatus::AlreadyMigrated;
            plan.target_metadata_location = Some(metadata_location.clone());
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
    let heads: Vec<(inventory::ReachableFile, ObjectUri, Option<u64>)> = stream::iter(parsed)
        .map(|(file, uri)| async move {
            match ctx.store.head(&uri.authority, &uri.key).await {
                Ok(meta) => Ok((file, uri, meta.map(|meta| meta.size))),
                Err(StoreError::NotFound) => Ok((file, uri, None)),
                Err(error) => Err(format!("{}: {error}", file.path)),
            }
        })
        .buffer_unordered(HEAD_CONCURRENCY)
        .try_collect()
        .await
        .map_err(MigrateError::Source)?;
    let mut objects = Vec::with_capacity(heads.len());
    for (file, uri, size) in heads {
        match size {
            Some(size) => objects.push(PlannedObject {
                path: file.path,
                bucket: uri.authority,
                key: uri.key,
                kind: file.kind,
                size,
            }),
            None if file.kind.best_effort() => plan
                .warnings
                .push(format!("previous metadata file missing: {}", file.path)),
            None => plan.missing_objects.push(file.path),
        }
    }
    objects.sort_by(|a, b| (a.kind.phase(), &a.path).cmp(&(b.kind.phase(), &b.path)));
    plan.object_count = objects.len();
    plan.total_bytes = objects.iter().map(|object| object.size).sum();
    plan.missing_objects.sort();
    if !plan.missing_objects.is_empty() {
        plan.objects = objects;
        return Ok(plan.block("missing-source-object"));
    }

    // Target objects with the same key (D6).
    let target_heads: Vec<(usize, Option<u64>)> = stream::iter(objects.iter().enumerate())
        .map(|(index, object)| async move {
            ctx.target_store
                .head(&object.bucket, &object.key)
                .await
                .map(|meta| (index, meta.map(|meta| meta.size)))
                .map_err(|error| format!("{}: {error}", object.path))
        })
        .buffer_unordered(HEAD_CONCURRENCY)
        .try_collect()
        .await
        .map_err(MigrateError::Target)?;
    for (index, target_size) in target_heads {
        let object = &objects[index];
        match target_size {
            None => {
                plan.objects_to_copy += 1;
                plan.bytes_to_copy += object.size;
            }
            Some(size) if size != object.size => plan.conflicts.push(ObjectConflict {
                path: object.path.clone(),
                source_size: object.size,
                target_size: size,
                checksum_mismatch: false,
            }),
            Some(_) => {}
        }
    }
    plan.conflicts.sort_by(|a, b| a.path.cmp(&b.path));
    plan.objects = objects;
    if !plan.conflicts.is_empty() {
        return Ok(plan.block("target-object-conflict"));
    }
    Ok(plan)
}
