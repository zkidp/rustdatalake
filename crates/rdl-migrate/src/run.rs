//! `rdl migrate run`: copy the planned objects to RustFS and register the tables.
//!
//! Per table (docs/MIGRATION.md "run 的执行顺序"): re-read the source catalog and skip
//! tables whose metadata location moved (`stale`); re-evaluate the target (D7);
//! create bucket, warehouse and namespace; copy in phases (data and delete files,
//! manifests, manifest lists, statistics, previous metadata, current metadata.json);
//! register only after every object is in place.
//!
//! Objects are written with `If-None-Match: *` and only when a HEAD found no object
//! with that key. A same-key object of a different size stops the table as
//! `blocked: target-object-conflict`; it is never overwritten.

use std::{
    collections::{BTreeSet, HashSet},
    fs::{File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::{
    error::{MigrateError, Result},
    inventory,
    plan::{
        Context, ObjectConflict, Plan, PlannedObject, TablePlan, TableStatus, TargetRef,
        TargetState, evaluate_target, format_version_number, mapped_metadata_log,
    },
    store::PutOutcome,
};

/// Objects larger than this are copied with a multipart upload.
pub const MULTIPART_THRESHOLD: u64 = 64 * 1024 * 1024;
/// Multipart part size.
pub const PART_SIZE: u64 = 16 * 1024 * 1024;
/// Test-only failure injection (see the crate documentation).
pub const ENV_FAIL_AFTER_OBJECTS: &str = "RDL_MIGRATE_FAIL_AFTER_OBJECTS";

#[derive(Clone, Debug)]
pub struct RunOptions {
    pub dry_run: bool,
    pub concurrency: usize,
    pub verify_checksums: bool,
    /// Fail with [`MigrateError::InjectedFailure`] after this many copied objects.
    pub fail_after_objects: Option<u64>,
    /// Append-only progress journal; `None` disables it. Ignored in dry-run.
    pub journal: Option<PathBuf>,
    /// Objects larger than this use a multipart upload ([`MULTIPART_THRESHOLD`] in the CLI).
    pub multipart_threshold: u64,
    /// Multipart part size, also the chunk size for `--verify-checksums`
    /// ([`PART_SIZE`] in the CLI). Bounds memory per object in flight.
    pub part_size: u64,
    /// `--allow-alternative-schemes` (T28): migrate `s3a://` / `s3n://` tables and set
    /// `allow-alternative-protocols` on their warehouse. Without it such tables stay
    /// `blocked: alt-scheme` even when the plan was made with the option.
    pub allow_alternative_schemes: bool,
}

impl RunOptions {
    /// Read [`ENV_FAIL_AFTER_OBJECTS`] from the environment.
    pub fn fail_after_from_env() -> Result<Option<u64>> {
        match std::env::var(ENV_FAIL_AFTER_OBJECTS) {
            Ok(value) => value.trim().parse().map(Some).map_err(|_| {
                MigrateError::InvalidArgument(format!(
                    "{ENV_FAIL_AFTER_OBJECTS} must be a non-negative integer"
                ))
            }),
            Err(_) => Ok(None),
        }
    }
}

/// Journal path for a plan file: `<plan>.journal.jsonl`.
pub fn journal_path(plan: &Path) -> PathBuf {
    let mut name = plan.as_os_str().to_owned();
    name.push(".journal.jsonl");
    PathBuf::from(name)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunStatus {
    /// Copied and registered.
    Migrated,
    /// Copied and re-registered with `overwrite: true`.
    Resynced,
    /// Already registered at the planned location; missing objects were filled in.
    AlreadyMigrated,
    /// Dry-run: the table would be copied and/or registered.
    Planned,
    /// The source moved on since the plan.
    Stale,
    Blocked,
    /// Skipped by the plan (non-Iceberg, view, filtered).
    Skipped,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRun {
    pub database: String,
    pub table: String,
    pub status: RunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// `register`, `register-overwrite` or `none`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub register: Option<String>,
    pub objects_copied: u64,
    pub bytes_copied: u64,
    /// Objects already present on the target (same key and size).
    pub objects_present: u64,
    /// Dry-run: objects that would be copied.
    pub objects_to_copy: u64,
    pub bytes_to_copy: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts: Vec<ObjectConflict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata_location: Option<String>,
}

impl TableRun {
    fn new(plan: &TablePlan, status: RunStatus) -> Self {
        Self {
            database: plan.database.clone(),
            table: plan.table.clone(),
            status,
            reason: None,
            register: None,
            objects_copied: 0,
            bytes_copied: 0,
            objects_present: 0,
            objects_to_copy: 0,
            bytes_to_copy: 0,
            conflicts: Vec::new(),
            metadata_location: plan.source_metadata_location.clone(),
        }
    }

    fn blocked(mut self, reason: impl Into<String>) -> Self {
        self.status = RunStatus::Blocked;
        self.reason = Some(reason.into());
        self
    }

    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatedResources {
    pub buckets: Vec<String>,
    pub warehouses: Vec<String>,
    pub namespaces: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunReport {
    pub dry_run: bool,
    pub objects_copied: u64,
    pub bytes_copied: u64,
    pub objects_present: u64,
    pub objects_to_copy: u64,
    pub bytes_to_copy: u64,
    /// Created resources, or in dry-run the resources that would be created.
    pub created: CreatedResources,
    /// Warehouses whose storage profile got `allow-alternative-protocols: true`
    /// (in dry-run: would get).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warehouse_settings: Vec<String>,
    pub tables: Vec<TableRun>,
}

impl RunReport {
    /// `0` when every migratable table completed, `2` when some table is blocked or stale.
    pub fn exit_code(&self) -> u8 {
        if self
            .tables
            .iter()
            .any(|table| matches!(table.status, RunStatus::Blocked | RunStatus::Stale))
        {
            2
        } else {
            0
        }
    }
}

struct Journal {
    file: Mutex<File>,
    path: PathBuf,
}

impl Journal {
    fn open(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|source| MigrateError::Io {
                path: path.to_owned(),
                source,
            })?;
        Ok(Self {
            file: Mutex::new(file),
            path: path.to_owned(),
        })
    }

    fn record(&self, mut event: serde_json::Value) -> Result<()> {
        event["ts_unix_ms"] = json!(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|elapsed| elapsed.as_millis() as u64)
                .unwrap_or(0)
        );
        let mut line = event.to_string();
        line.push('\n');
        let mut file = self.file.lock().map_err(|_| MigrateError::Io {
            path: self.path.clone(),
            source: std::io::Error::other("journal lock poisoned"),
        })?;
        file.write_all(line.as_bytes())
            .map_err(|source| MigrateError::Io {
                path: self.path.clone(),
                source,
            })
    }
}

/// Outcome of copying one object.
enum ObjectOutcome {
    Present,
    Copied(u64),
    WouldCopy(u64),
    Conflict(ObjectConflict),
    /// Not attempted because the table already hit a conflict.
    NotAttempted,
}

struct Runner<'a> {
    ctx: &'a Context<'a>,
    options: &'a RunOptions,
    journal: Option<Journal>,
    copied: AtomicU64,
    ensured: Mutex<HashSet<(String, String)>>,
    /// Warehouses already checked or switched to `allow-alternative-protocols`.
    alternative_enabled: Mutex<HashSet<String>>,
}

/// Execute a plan. `options.dry_run` makes it read-only.
pub async fn run_plan(ctx: &Context<'_>, plan: &Plan, options: &RunOptions) -> Result<RunReport> {
    if !plan.mappings.is_empty() {
        return Err(MigrateError::InvalidArgument(
            "path mappings are not supported by this version (T31)".into(),
        ));
    }
    let journal = match (&options.journal, options.dry_run) {
        (Some(path), false) => Some(Journal::open(path)?),
        _ => None,
    };
    let runner = Runner {
        ctx,
        options,
        journal,
        copied: AtomicU64::new(0),
        ensured: Mutex::new(HashSet::new()),
        alternative_enabled: Mutex::new(HashSet::new()),
    };
    let mut report = RunReport {
        dry_run: options.dry_run,
        objects_copied: 0,
        bytes_copied: 0,
        objects_present: 0,
        objects_to_copy: 0,
        bytes_to_copy: 0,
        created: CreatedResources::default(),
        warehouse_settings: Vec::new(),
        tables: Vec::new(),
    };
    let mut cache = crate::plan::TargetCache::default();
    for table in &plan.tables {
        let result = runner
            .run_table(
                table,
                &mut cache,
                &mut report.created,
                &mut report.warehouse_settings,
            )
            .await?;
        report.objects_copied += result.objects_copied;
        report.bytes_copied += result.bytes_copied;
        report.objects_present += result.objects_present;
        report.objects_to_copy += result.objects_to_copy;
        report.bytes_to_copy += result.bytes_to_copy;
        if let Some(journal) = &runner.journal {
            journal.record(json!({
                "event": "table",
                "table": result.qualified_name(),
                "status": result.status,
                "reason": result.reason,
                "objects_copied": result.objects_copied,
                "bytes_copied": result.bytes_copied,
            }))?;
        }
        report.tables.push(result);
    }
    Ok(report)
}

impl Runner<'_> {
    fn part_size(&self) -> u64 {
        self.options.part_size.max(1)
    }

    /// Compare the SHA-256 of the source and target objects, reading both in
    /// `part_size` ranges so memory stays bounded for large data files.
    async fn checksums_match(&self, object: &PlannedObject) -> Result<bool> {
        let ctx = self.ctx;
        let mut source_hash = Sha256::new();
        let mut target_hash = Sha256::new();
        let mut offset = 0u64;
        while offset < object.size {
            let len = self.part_size().min(object.size - offset);
            let (source, target) = futures::try_join!(
                async {
                    ctx.store
                        .get_range(&object.bucket, &object.key, offset, len)
                        .await
                        .map_err(|error| MigrateError::Source(format!("{}: {error}", object.path)))
                },
                async {
                    ctx.target_store
                        .get_range(&object.bucket, &object.key, offset, len)
                        .await
                        .map_err(|error| MigrateError::Target(format!("{}: {error}", object.path)))
                },
            )?;
            if source.len() as u64 != len || target.len() as u64 != len {
                return Ok(false);
            }
            source_hash.update(&source);
            target_hash.update(&target);
            offset += len;
        }
        Ok(source_hash.finalize() == target_hash.finalize())
    }

    async fn run_table(
        &self,
        plan: &TablePlan,
        cache: &mut crate::plan::TargetCache,
        created: &mut CreatedResources,
        warehouse_settings: &mut Vec<String>,
    ) -> Result<TableRun> {
        let ctx = self.ctx;
        match plan.status {
            TableStatus::Blocked => {
                let mut run = TableRun::new(plan, RunStatus::Blocked);
                run.reason = plan.reason.clone();
                return Ok(run);
            }
            TableStatus::SkippedNonIceberg | TableStatus::SkippedView | TableStatus::Filtered => {
                return Ok(TableRun::new(plan, RunStatus::Skipped));
            }
            TableStatus::Ready | TableStatus::AlreadyMigrated | TableStatus::Resync => {}
        }
        let run = TableRun::new(plan, RunStatus::Planned);
        if plan.alternative_scheme && !self.options.allow_alternative_schemes {
            return Ok(run.blocked("alt-scheme"));
        }
        let (Some(planned_location), Some(target)) = (
            plan.source_metadata_location.as_deref(),
            plan.target.as_ref(),
        ) else {
            return Err(MigrateError::InvalidArgument(format!(
                "plan entry {} lacks a metadata location or target",
                plan.qualified_name()
            )));
        };
        let mapped_location = plan
            .mapped_metadata_location
            .as_deref()
            .unwrap_or(planned_location);

        // 1. The source must still be at the planned metadata location (D7).
        let current = ctx.source.table(&plan.database, &plan.table).await?;
        if current.as_ref().and_then(|table| table.metadata_location()) != Some(planned_location) {
            let mut run = run;
            run.status = RunStatus::Stale;
            run.reason = Some("source metadata location changed since the plan".into());
            return Ok(run);
        }
        let metadata = match inventory::read_metadata(ctx.store, planned_location).await {
            Ok(metadata) => metadata,
            Err(error) => {
                let detail = match error {
                    inventory::InventoryError::Unreadable(detail) => detail,
                    inventory::InventoryError::Scheme(_) => "scheme".into(),
                };
                return Ok(run.blocked(format!("source-unreadable:{detail}")));
            }
        };

        // 2. Re-evaluate the target.
        let warehouse = ctx.catalog.warehouse(&target.warehouse).await?;
        if let Some(info) = &warehouse
            && !info
                .allowed_format_versions
                .contains(&format_version_number(&metadata))
        {
            return Ok(run.blocked("format-version"));
        }
        let metadata_log = mapped_metadata_log(&metadata);
        let uuid = metadata.uuid().to_string();
        let state = evaluate_target(
            ctx.catalog,
            warehouse.as_ref(),
            &target.namespace,
            &target.table,
            &uuid,
            mapped_location,
            &metadata_log,
        )
        .await?;
        let register = match &state {
            TargetState::Absent => Some(false),
            TargetState::Resync { .. } => Some(true),
            TargetState::AlreadyMigrated => None,
            TargetState::Diverged { .. } => return Ok(run.blocked("diverged")),
            TargetState::NameConflict { .. } => return Ok(run.blocked("name-conflict")),
            TargetState::UuidConflict => return Ok(run.blocked("uuid-conflict")),
        };
        let mut run = run;
        run.register = Some(
            match register {
                Some(false) => "register",
                Some(true) => "register-overwrite",
                None => "none",
            }
            .to_owned(),
        );

        // 3. Target resources.
        self.ensure_resources(cache, target, created).await?;
        if plan.alternative_scheme {
            self.ensure_alternative_protocols(cache, &target.warehouse, warehouse_settings)
                .await?;
        }

        // 4. Copy, phase by phase.
        let conflict = AtomicBool::new(false);
        let phases: BTreeSet<u8> = plan.objects.iter().map(|o| o.kind.phase()).collect();
        for phase in phases {
            let objects: Vec<&PlannedObject> = plan
                .objects
                .iter()
                .filter(|object| object.kind.phase() == phase)
                .collect();
            let outcomes: Vec<ObjectOutcome> = stream::iter(objects)
                .map(|object| self.copy_object(plan, object, &conflict))
                .buffer_unordered(self.options.concurrency.max(1))
                .try_collect()
                .await?;
            for outcome in outcomes {
                match outcome {
                    ObjectOutcome::Present => run.objects_present += 1,
                    ObjectOutcome::Copied(size) => {
                        run.objects_copied += 1;
                        run.bytes_copied += size;
                    }
                    ObjectOutcome::WouldCopy(size) => {
                        run.objects_to_copy += 1;
                        run.bytes_to_copy += size;
                    }
                    ObjectOutcome::Conflict(found) => run.conflicts.push(found),
                    ObjectOutcome::NotAttempted => {}
                }
            }
            if !run.conflicts.is_empty() {
                run.conflicts.sort_by(|a, b| a.path.cmp(&b.path));
                if let Some(journal) = &self.journal {
                    journal.record(json!({
                        "event": "conflict",
                        "table": plan.qualified_name(),
                        "conflicts": run.conflicts,
                    }))?;
                }
                run.register = None;
                return Ok(run.blocked("target-object-conflict"));
            }
        }

        if self.options.dry_run {
            return Ok(run);
        }

        // 5. Register.
        match register {
            None => run.status = RunStatus::AlreadyMigrated,
            Some(overwrite) => {
                if overwrite {
                    // The target must still be an ancestor of the source (D7).
                    let current = warehouse.as_ref().map(|info| &info.id);
                    let still = match current {
                        Some(id) => ctx
                            .catalog
                            .load_table(id, &target.namespace, &target.table)
                            .await?
                            .filter(|table| table.uuid == uuid.to_ascii_lowercase())
                            .and_then(|table| table.metadata_location),
                        None => None,
                    };
                    match still {
                        Some(location) if location == mapped_location => {
                            run.status = RunStatus::AlreadyMigrated;
                            return Ok(run);
                        }
                        Some(location) if metadata_log.contains(&location) => {}
                        _ => {
                            run.register = None;
                            return Ok(run.blocked("diverged"));
                        }
                    }
                }
                let warehouse_id = match &warehouse {
                    Some(info) => info.id.clone(),
                    None => ctx
                        .catalog
                        .warehouse(&target.warehouse)
                        .await?
                        .map(|info| info.id)
                        .ok_or_else(|| MigrateError::Catalog {
                            operation: "find warehouse",
                            message: format!("warehouse {} does not exist", target.warehouse),
                        })?,
                };
                let outcome = ctx
                    .catalog
                    .register(
                        &warehouse_id,
                        &target.namespace,
                        &target.table,
                        mapped_location,
                        overwrite,
                    )
                    .await;
                if let Some(journal) = &self.journal {
                    journal.record(json!({
                        "event": "register",
                        "table": plan.qualified_name(),
                        "target": format!("{}.{}.{}", target.warehouse, target.namespace, target.table),
                        "metadata_location": mapped_location,
                        "overwrite": overwrite,
                        "result": match &outcome { Ok(()) => "ok".to_owned(), Err(error) => error.to_string() },
                    }))?;
                }
                outcome?;
                run.status = if overwrite {
                    RunStatus::Resynced
                } else {
                    RunStatus::Migrated
                };
            }
        }
        Ok(run)
    }

    /// Idempotently set `allow-alternative-protocols: true` on `warehouse` (T28).
    async fn ensure_alternative_protocols(
        &self,
        cache: &mut crate::plan::TargetCache,
        warehouse: &str,
        changed: &mut Vec<String>,
    ) -> Result<()> {
        let done = self
            .alternative_enabled
            .lock()
            .map(|set| set.contains(warehouse))
            .unwrap_or(false);
        if done {
            return Ok(());
        }
        let switched = if self.options.dry_run {
            !cache
                .warehouse(self.ctx.catalog, warehouse)
                .await?
                .is_some_and(|info| info.allow_alternative_protocols)
        } else {
            let switched = self
                .ctx
                .catalog
                .enable_alternative_protocols(warehouse)
                .await?;
            if let Some(journal) = &self.journal {
                journal.record(json!({
                    "event": "warehouse-setting",
                    "warehouse": warehouse,
                    "allow_alternative_protocols": true,
                    "changed": switched,
                }))?;
            }
            switched
        };
        if switched && !changed.iter().any(|name| name == warehouse) {
            changed.push(warehouse.to_owned());
        }
        if let Ok(mut set) = self.alternative_enabled.lock() {
            set.insert(warehouse.to_owned());
        }
        Ok(())
    }

    async fn ensure_resources(
        &self,
        cache: &mut crate::plan::TargetCache,
        target: &TargetRef,
        created: &mut CreatedResources,
    ) -> Result<()> {
        if self.options.dry_run {
            let mut create = crate::plan::TargetResources::default();
            cache.note_resources(self.ctx, target, &mut create).await?;
            for bucket in create.buckets {
                if !created.buckets.contains(&bucket) {
                    created.buckets.push(bucket);
                }
            }
            for warehouse in create.warehouses {
                if !created.warehouses.contains(&warehouse) {
                    created.warehouses.push(warehouse);
                }
            }
            for namespace in create.namespaces {
                let name = format!("{}.{}", namespace.warehouse, namespace.namespace);
                if !created.namespaces.contains(&name) {
                    created.namespaces.push(name);
                }
            }
            return Ok(());
        }
        let key = (target.bucket.clone(), target.namespace.clone());
        let done = self
            .ensured
            .lock()
            .map(|set| set.contains(&key))
            .unwrap_or(false);
        if done {
            return Ok(());
        }
        let [bucket, warehouse, namespace] = self
            .ctx
            .catalog
            .ensure_resources(&target.bucket, &target.namespace)
            .await?;
        if bucket {
            created.buckets.push(target.bucket.clone());
        }
        if warehouse {
            created.warehouses.push(target.warehouse.clone());
        }
        if namespace {
            created
                .namespaces
                .push(format!("{}.{}", target.warehouse, target.namespace));
        }
        if let Ok(mut set) = self.ensured.lock() {
            set.insert(key);
        }
        Ok(())
    }

    async fn copy_object(
        &self,
        plan: &TablePlan,
        object: &PlannedObject,
        conflict: &AtomicBool,
    ) -> Result<ObjectOutcome> {
        let ctx = self.ctx;
        let target_error = |error: crate::error::StoreError| {
            MigrateError::Target(format!("{}: {error}", object.path))
        };
        let source_error = |error: crate::error::StoreError| {
            MigrateError::Source(format!("{}: {error}", object.path))
        };
        let conflict_with = |target_size: u64, checksum_mismatch: bool| {
            conflict.store(true, Ordering::SeqCst);
            ObjectOutcome::Conflict(ObjectConflict {
                path: object.path.clone(),
                source_size: object.size,
                target_size,
                checksum_mismatch,
            })
        };

        if let Some(existing) = ctx
            .target_store
            .head(&object.bucket, &object.key)
            .await
            .map_err(target_error)?
        {
            if existing.size != object.size {
                return Ok(conflict_with(existing.size, false));
            }
            if self.options.verify_checksums && !self.checksums_match(object).await? {
                return Ok(conflict_with(existing.size, true));
            }
            return Ok(ObjectOutcome::Present);
        }
        if self.options.dry_run {
            return Ok(ObjectOutcome::WouldCopy(object.size));
        }
        if conflict.load(Ordering::SeqCst) {
            return Ok(ObjectOutcome::NotAttempted);
        }

        let outcome = if object.size > self.options.multipart_threshold {
            self.copy_multipart(object).await?
        } else {
            let body = ctx
                .store
                .get(&object.bucket, &object.key)
                .await
                .map_err(source_error)?;
            if body.len() as u64 != object.size {
                return Err(MigrateError::Source(format!(
                    "{}: read {} bytes, planned {}",
                    object.path,
                    body.len(),
                    object.size
                )));
            }
            ctx.target_store
                .put_if_absent(&object.bucket, &object.key, body)
                .await
                .map_err(target_error)?
        };

        let written = ctx
            .target_store
            .head(&object.bucket, &object.key)
            .await
            .map_err(target_error)?;
        if outcome == PutOutcome::AlreadyExists {
            // Someone else wrote this key between our HEAD and PUT.
            return Ok(match written {
                Some(meta) if meta.size == object.size => ObjectOutcome::Present,
                Some(meta) => conflict_with(meta.size, false),
                None => {
                    return Err(MigrateError::Target(format!(
                        "{}: conditional write refused but no object exists",
                        object.path
                    )));
                }
            });
        }
        match written {
            Some(meta) if meta.size == object.size => {}
            other => {
                return Err(MigrateError::Target(format!(
                    "{}: size after copy is {:?}, expected {}",
                    object.path,
                    other.map(|meta| meta.size),
                    object.size
                )));
            }
        }
        if let Some(journal) = &self.journal {
            journal.record(json!({
                "event": "copy",
                "table": plan.qualified_name(),
                "path": object.path,
                "kind": object.kind,
                "bytes": object.size,
            }))?;
        }
        let copied = self.copied.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(limit) = self.options.fail_after_objects
            && copied >= limit
        {
            return Err(MigrateError::InjectedFailure(limit));
        }
        Ok(ObjectOutcome::Copied(object.size))
    }

    async fn copy_multipart(&self, object: &PlannedObject) -> Result<PutOutcome> {
        let ctx = self.ctx;
        let target_error = |error: crate::error::StoreError| {
            MigrateError::Target(format!("{}: {error}", object.path))
        };
        let upload_id = ctx
            .target_store
            .create_multipart(&object.bucket, &object.key)
            .await
            .map_err(target_error)?;
        let result: Result<PutOutcome> = async {
            let mut parts = Vec::new();
            let mut offset = 0u64;
            let mut number = 1i32;
            while offset < object.size {
                let len = self.part_size().min(object.size - offset);
                let body: Bytes = ctx
                    .store
                    .get_range(&object.bucket, &object.key, offset, len)
                    .await
                    .map_err(|error| MigrateError::Source(format!("{}: {error}", object.path)))?;
                if body.len() as u64 != len {
                    return Err(MigrateError::Source(format!(
                        "{}: range read returned {} bytes, expected {len}",
                        object.path,
                        body.len()
                    )));
                }
                let etag = ctx
                    .target_store
                    .upload_part(&object.bucket, &object.key, &upload_id, number, body)
                    .await
                    .map_err(target_error)?;
                parts.push((number, etag));
                offset += len;
                number += 1;
            }
            ctx.target_store
                .complete_multipart_if_absent(&object.bucket, &object.key, &upload_id, parts)
                .await
                .map_err(target_error)
        }
        .await;
        match result {
            Ok(PutOutcome::Written) => Ok(PutOutcome::Written),
            other => {
                // S3 semantics: abort the upload on failure (no retry).
                if let Err(error) = ctx
                    .target_store
                    .abort_multipart(&object.bucket, &object.key, &upload_id)
                    .await
                {
                    tracing::warn!(path = %object.path, %error, "aborting the multipart upload failed");
                }
                other
            }
        }
    }
}
