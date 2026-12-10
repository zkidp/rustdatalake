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
//!
//! Tables planned with `action: rewrite` (T31, D8) run in the order byte copies →
//! position deletes → manifests → manifest lists → previous metadata → current
//! metadata.json, so every rewritten file is written only after the files it
//! references, with their new sizes, are on the target. Rewritten objects carry the
//! D6 markers; an existing object with this table's markers is reused (its actual
//! length goes into the referencing file), anything else is a conflict.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs::{File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use iceberg::spec::{FormatVersion, ManifestFile, ManifestList, TableMetadata};

use crate::{
    error::{MigrateError, Result},
    inventory::{self, ObjectKind},
    location::ObjectUri,
    mapping::PathMapping,
    plan::{
        Action, Context, ObjectConflict, Plan, PlannedObject, TablePlan, TableStatus, TargetRef,
        TargetState, evaluate_target, format_version_number, mapped_metadata_log,
    },
    rewrite::{
        RewriteError,
        manifest::{check_manifest, rewrite_manifest},
        manifest_list::{SnapshotIds, check_manifest_list, rewrite_manifest_list},
        markers, markers_match,
        metadata_json::rewrite_metadata_json,
        position_delete::rewrite_position_delete,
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
    /// Path rewriting failed for this table (T31): a rewritten file failed its
    /// read-back check or could not be rewritten. Not registered; exit code 1.
    Failed,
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
    /// Rewrite tables (T31): objects rewritten and written in this run, their bytes,
    /// rewritten objects found on the target (with this table's markers), and in
    /// dry-run the objects that would be rewritten.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub objects_rewritten: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub bytes_rewritten: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub rewritten_present: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub objects_to_rewrite: u64,
    /// Time spent rewriting (including read-back checks) and in read-back checks.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub rewrite_ms: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub readback_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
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
            objects_rewritten: 0,
            bytes_rewritten: 0,
            rewritten_present: 0,
            objects_to_rewrite: 0,
            rewrite_ms: 0,
            readback_ms: 0,
            warnings: Vec::new(),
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
    /// Rewritten objects written, their bytes, and in dry-run those that would be (T31).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub objects_rewritten: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub bytes_rewritten: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub objects_to_rewrite: u64,
    pub tables: Vec<TableRun>,
}

impl RunReport {
    /// `0` when every migratable table completed, `2` when some table is blocked or
    /// stale, `1` when rewriting failed for some table.
    pub fn exit_code(&self) -> u8 {
        if self
            .tables
            .iter()
            .any(|table| table.status == RunStatus::Failed)
        {
            return 1;
        }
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

/// Outcome of copying or rewriting one object.
enum ObjectOutcome {
    Present,
    Copied(u64),
    WouldCopy(u64),
    Conflict(ObjectConflict),
    /// Not attempted because the table already hit a conflict.
    NotAttempted,
    /// A rewritten object with this table's markers is on the target (its size).
    RewrittenPresent(u64),
    /// Rewritten and written now (its size).
    Rewritten(u64),
    /// Dry-run: would be rewritten.
    WouldRewrite,
    /// Rewriting failed (the table fails).
    Failed(String),
    /// A best-effort object (previous metadata) could not be rewritten.
    Skipped(String),
}

/// Why a rewrite table stopped before registration.
enum Stop {
    Blocked(&'static str),
    Failed(String),
}

/// What rewriting a phase needs from the phases before it.
struct RewriteInputs {
    /// Table format version (manifest lists are parsed and written with it).
    version: FormatVersion,
    /// Source manifest-list entries by manifest path (sequence numbers to inherit).
    manifests: HashMap<String, ManifestFile>,
    /// Snapshot of each manifest list, by source path.
    snapshots: HashMap<String, SnapshotIds>,
    /// Sizes of position delete files on the target, by source path.
    position_delete_sizes: HashMap<String, u64>,
    /// Lengths of manifests on the target, by source path.
    manifest_lengths: HashMap<String, i64>,
}

#[derive(Default)]
struct Timers {
    rewrite_us: AtomicU64,
    readback_us: AtomicU64,
}

fn elapsed_us(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

struct Runner<'a> {
    ctx: &'a Context<'a>,
    options: &'a RunOptions,
    mapping: PathMapping,
    journal: Option<Journal>,
    copied: AtomicU64,
    ensured: Mutex<HashSet<(String, String)>>,
    /// Warehouses already checked or switched to `allow-alternative-protocols`.
    alternative_enabled: Mutex<HashSet<String>>,
}

/// Execute a plan. `options.dry_run` makes it read-only.
pub async fn run_plan(ctx: &Context<'_>, plan: &Plan, options: &RunOptions) -> Result<RunReport> {
    let journal = match (&options.journal, options.dry_run) {
        (Some(path), false) => Some(Journal::open(path)?),
        _ => None,
    };
    let runner = Runner {
        ctx,
        options,
        mapping: PathMapping::new(&plan.mappings),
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
        objects_rewritten: 0,
        bytes_rewritten: 0,
        objects_to_rewrite: 0,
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
        report.objects_rewritten += result.objects_rewritten;
        report.bytes_rewritten += result.bytes_rewritten;
        report.objects_to_rewrite += result.objects_to_rewrite;
        if let Some(journal) = &runner.journal {
            let mut event = json!({
                "event": "table",
                "table": result.qualified_name(),
                "status": result.status,
                "reason": result.reason,
                "objects_copied": result.objects_copied,
                "bytes_copied": result.bytes_copied,
            });
            if table.action == Some(Action::Rewrite) {
                event["objects_rewritten"] = json!(result.objects_rewritten);
                event["bytes_rewritten"] = json!(result.bytes_rewritten);
                event["rewritten_present"] = json!(result.rewritten_present);
                event["rewrite_ms"] = json!(result.rewrite_ms);
                event["readback_ms"] = json!(result.readback_ms);
            }
            journal.record(event)?;
        }
        report.tables.push(result);
    }
    Ok(report)
}

fn source_uri(object: &PlannedObject) -> Result<ObjectUri> {
    ObjectUri::parse(&object.path).ok_or_else(|| {
        MigrateError::InvalidArgument(format!("invalid source path {}", object.path))
    })
}

impl Runner<'_> {
    fn part_size(&self) -> u64 {
        self.options.part_size.max(1)
    }

    /// Compare the SHA-256 of the source and target objects, reading both in
    /// `part_size` ranges so memory stays bounded for large data files.
    async fn checksums_match(&self, object: &PlannedObject) -> Result<bool> {
        let ctx = self.ctx;
        let uri = source_uri(object)?;
        let mut source_hash = Sha256::new();
        let mut target_hash = Sha256::new();
        let mut offset = 0u64;
        while offset < object.size {
            let len = self.part_size().min(object.size - offset);
            let (bucket, key) = object.target_bucket_key();
            let (source, target) = futures::try_join!(
                async {
                    ctx.store
                        .get_range_uri(&uri, offset, len)
                        .await
                        .map_err(|error| MigrateError::Source(format!("{}: {error}", object.path)))
                },
                async {
                    ctx.target_store
                        .get_range(&bucket, &key, offset, len)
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
            Err(inventory::InventoryError::Unavailable(detail)) => {
                return Err(MigrateError::Source(detail));
            }
            Err(error) => {
                let detail = match error {
                    inventory::InventoryError::Unreadable(detail) => detail,
                    inventory::InventoryError::Scheme(_) => "scheme".into(),
                    inventory::InventoryError::Unavailable(_) => unreachable!(),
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
        let metadata_log = mapped_metadata_log(&metadata, &self.mapping);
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

        // 4. Copy (or rewrite), phase by phase.
        if plan.action == Some(Action::Rewrite) {
            match self.rewrite_table(plan, &metadata, &mut run).await? {
                Some(Stop::Blocked(reason)) => {
                    run.register = None;
                    return Ok(run.blocked(reason));
                }
                Some(Stop::Failed(reason)) => {
                    if let Some(journal) = &self.journal {
                        journal.record(json!({
                            "event": "rewrite-failed",
                            "table": plan.qualified_name(),
                            "reason": reason,
                        }))?;
                    }
                    run.register = None;
                    run.status = RunStatus::Failed;
                    run.reason = Some(reason);
                    return Ok(run);
                }
                None => {}
            }
            return self
                .finish(
                    plan,
                    target,
                    &warehouse,
                    mapped_location,
                    &metadata_log,
                    &uuid,
                    register,
                    run,
                )
                .await;
        }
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
                    other => {
                        return Err(MigrateError::InvalidArgument(format!(
                            "{}: unexpected rewrite outcome in a copy table ({})",
                            plan.qualified_name(),
                            outcome_name(&other)
                        )));
                    }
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

        self.finish(
            plan,
            target,
            &warehouse,
            mapped_location,
            &metadata_log,
            &uuid,
            register,
            run,
        )
        .await
    }

    /// Register the table once every object is in place (step 9).
    #[allow(clippy::too_many_arguments)]
    async fn finish(
        &self,
        plan: &TablePlan,
        target: &TargetRef,
        warehouse: &Option<crate::target::WarehouseInfo>,
        mapped_location: &str,
        metadata_log: &[String],
        uuid: &str,
        register: Option<bool>,
        mut run: TableRun,
    ) -> Result<TableRun> {
        let ctx = self.ctx;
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
                let warehouse_id = match warehouse {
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
        let (bucket, key) = object.target_bucket_key();
        let target_error = |error: crate::error::StoreError| {
            MigrateError::Target(format!("{}: {error}", object.target_location()))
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
                target_path: object.target_path.clone(),
                foreign_object: false,
            })
        };

        if let Some(existing) = ctx
            .target_store
            .head(&bucket, &key)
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
            let uri = source_uri(object)?;
            let body = ctx.store.get_uri(&uri).await.map_err(source_error)?;
            if body.len() as u64 != object.size {
                return Err(MigrateError::Source(format!(
                    "{}: read {} bytes, planned {}",
                    object.path,
                    body.len(),
                    object.size
                )));
            }
            ctx.target_store
                .put_if_absent(&bucket, &key, body)
                .await
                .map_err(target_error)?
        };

        let written = ctx
            .target_store
            .head(&bucket, &key)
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
            let mut event = json!({
                "event": "copy",
                "table": plan.qualified_name(),
                "path": object.path,
                "kind": object.kind,
                "bytes": object.size,
            });
            if let Some(target) = &object.target_path {
                event["target_path"] = json!(target);
            }
            journal.record(event)?;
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
        let (bucket, key) = object.target_bucket_key();
        let (bucket, key) = (bucket.as_str(), key.as_str());
        let target_error = |error: crate::error::StoreError| {
            MigrateError::Target(format!("{}: {error}", object.target_location()))
        };
        let upload_id = ctx
            .target_store
            .create_multipart(bucket, key)
            .await
            .map_err(target_error)?;
        let result: Result<PutOutcome> = async {
            let uri = source_uri(object)?;
            let mut parts = Vec::new();
            let mut offset = 0u64;
            let mut number = 1i32;
            while offset < object.size {
                let len = self.part_size().min(object.size - offset);
                let body: Bytes = ctx
                    .store
                    .get_range_uri(&uri, offset, len)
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
                    .upload_part(bucket, key, &upload_id, number, body)
                    .await
                    .map_err(target_error)?;
                parts.push((number, etag));
                offset += len;
                number += 1;
            }
            ctx.target_store
                .complete_multipart_if_absent(bucket, key, &upload_id, parts)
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
                    .abort_multipart(bucket, key, &upload_id)
                    .await
                {
                    tracing::warn!(path = %object.path, %error, "aborting the multipart upload failed");
                }
                other
            }
        }
    }

    /// Rewrite a table (T31): byte copies, position deletes, manifests, manifest
    /// lists, previous metadata, current metadata.json, phase by phase. `None` when
    /// every object is in place.
    async fn rewrite_table(
        &self,
        plan: &TablePlan,
        metadata: &TableMetadata,
        run: &mut TableRun,
    ) -> Result<Option<Stop>> {
        let uuid = metadata.uuid().to_string();
        let conflict = AtomicBool::new(false);
        let timers = Timers::default();
        let mut inputs = RewriteInputs {
            snapshots: metadata
                .snapshots()
                .map(|snapshot| {
                    (
                        snapshot.manifest_list().to_owned(),
                        SnapshotIds {
                            snapshot_id: snapshot.snapshot_id(),
                            parent_snapshot_id: snapshot.parent_snapshot_id(),
                            sequence_number: snapshot.sequence_number(),
                        },
                    )
                })
                .collect(),
            version: metadata.format_version(),
            manifests: HashMap::new(),
            position_delete_sizes: HashMap::new(),
            manifest_lengths: HashMap::new(),
        };
        let phases: BTreeSet<u8> = plan
            .objects
            .iter()
            .map(PlannedObject::rewrite_phase)
            .collect();
        let mut stop = None;
        for phase in phases {
            if phase == 2 && !self.options.dry_run {
                inputs.manifests = self.source_manifest_entries(plan, metadata).await?;
            }
            let objects: Vec<&PlannedObject> = plan
                .objects
                .iter()
                .filter(|object| object.rewrite_phase() == phase)
                .collect();
            let inputs_ref = &inputs;
            let (uuid_ref, conflict_ref, timers_ref) = (&uuid, &conflict, &timers);
            let outcomes: Vec<(&PlannedObject, ObjectOutcome)> = stream::iter(objects)
                .map(|object| async move {
                    let outcome = if object.rewrite {
                        self.rewrite_object(
                            plan,
                            object,
                            uuid_ref,
                            conflict_ref,
                            inputs_ref,
                            timers_ref,
                        )
                        .await?
                    } else {
                        self.copy_object(plan, object, conflict_ref).await?
                    };
                    Ok::<_, MigrateError>((object, outcome))
                })
                .buffer_unordered(self.options.concurrency.max(1))
                .try_collect()
                .await?;
            let mut failures = Vec::new();
            for (object, outcome) in outcomes {
                let mut target_size = None;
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
                    ObjectOutcome::RewrittenPresent(size) => {
                        run.rewritten_present += 1;
                        target_size = Some(size);
                    }
                    ObjectOutcome::Rewritten(size) => {
                        run.objects_rewritten += 1;
                        run.bytes_rewritten += size;
                        target_size = Some(size);
                    }
                    ObjectOutcome::WouldRewrite => run.objects_to_rewrite += 1,
                    ObjectOutcome::Failed(reason) => {
                        failures.push(format!("{}: {reason}", object.path))
                    }
                    ObjectOutcome::Skipped(warning) => run.warnings.push(warning),
                }
                if let Some(size) = target_size {
                    match object.kind {
                        ObjectKind::DeleteFile => {
                            inputs
                                .position_delete_sizes
                                .insert(object.path.clone(), size);
                        }
                        ObjectKind::Manifest => {
                            let length = i64::try_from(size).map_err(|_| {
                                MigrateError::Target(format!("{}: length overflow", object.path))
                            })?;
                            inputs.manifest_lengths.insert(object.path.clone(), length);
                        }
                        _ => {}
                    }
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
                stop = Some(Stop::Blocked("target-object-conflict"));
                break;
            }
            if !failures.is_empty() {
                failures.sort();
                stop = Some(Stop::Failed(failures.join("; ")));
                break;
            }
        }
        run.rewrite_ms = timers.rewrite_us.load(Ordering::SeqCst) / 1000;
        run.readback_ms = timers.readback_us.load(Ordering::SeqCst) / 1000;
        Ok(stop)
    }

    /// Source manifest-list entries of every manifest, read from the planned manifest
    /// lists (first occurrence wins: a manifest has the same entry in every list).
    async fn source_manifest_entries(
        &self,
        plan: &TablePlan,
        metadata: &TableMetadata,
    ) -> Result<HashMap<String, ManifestFile>> {
        let version = metadata.format_version();
        let lists: Vec<ManifestList> =
            stream::iter(
                plan.objects
                    .iter()
                    .filter(|object| object.kind == ObjectKind::ManifestList),
            )
            .map(|object| async move {
                let uri = source_uri(object)?;
                let bytes =
                    self.ctx.store.get_uri(&uri).await.map_err(|error| {
                        MigrateError::Source(format!("{}: {error}", object.path))
                    })?;
                ManifestList::parse_with_version(&bytes, version)
                    .map_err(|error| MigrateError::Source(format!("{}: {error}", object.path)))
            })
            .buffer_unordered(self.options.concurrency.max(1))
            .try_collect()
            .await?;
        let mut entries = HashMap::new();
        for list in lists {
            for manifest in list.consume_entries() {
                entries
                    .entry(manifest.manifest_path.clone())
                    .or_insert(manifest);
            }
        }
        Ok(entries)
    }

    /// Rewrite one object and write it with the D6 markers, unless an object with this
    /// table's markers is already there.
    async fn rewrite_object(
        &self,
        plan: &TablePlan,
        object: &PlannedObject,
        uuid: &str,
        conflict: &AtomicBool,
        inputs: &RewriteInputs,
        timers: &Timers,
    ) -> Result<ObjectOutcome> {
        let ctx = self.ctx;
        let (bucket, key) = object.target_bucket_key();
        let target_location = object.target_location();
        let target_error = |error: crate::error::StoreError| {
            MigrateError::Target(format!("{target_location}: {error}"))
        };
        let conflict_with = |target_size: u64| {
            conflict.store(true, Ordering::SeqCst);
            ObjectOutcome::Conflict(ObjectConflict {
                path: object.path.clone(),
                source_size: object.size,
                target_size,
                checksum_mismatch: false,
                target_path: object.target_path.clone(),
                foreign_object: true,
            })
        };
        if let Some(existing) = ctx
            .target_store
            .head(&bucket, &key)
            .await
            .map_err(target_error)?
        {
            return Ok(if markers_match(&existing.metadata, &object.path, uuid) {
                ObjectOutcome::RewrittenPresent(existing.size)
            } else {
                conflict_with(existing.size)
            });
        }
        if self.options.dry_run {
            return Ok(ObjectOutcome::WouldRewrite);
        }
        if conflict.load(Ordering::SeqCst) {
            return Ok(ObjectOutcome::NotAttempted);
        }

        let uri = source_uri(object)?;
        let source = ctx
            .store
            .get_uri(&uri)
            .await
            .map_err(|error| MigrateError::Source(format!("{}: {error}", object.path)))?;
        if source.len() as u64 != object.size {
            return Err(MigrateError::Source(format!(
                "{}: read {} bytes, planned {}",
                object.path,
                source.len(),
                object.size
            )));
        }
        let started = Instant::now();
        let produced = self
            .produce(object, source, target_location, inputs, timers)
            .await;
        timers
            .rewrite_us
            .fetch_add(elapsed_us(started), Ordering::SeqCst);
        let body = match produced {
            Ok(body) => body,
            Err(error) if object.kind == ObjectKind::PreviousMetadata => {
                return Ok(ObjectOutcome::Skipped(format!(
                    "previous metadata file not rewritten: {}: {error}",
                    object.path
                )));
            }
            Err(error) => return Ok(ObjectOutcome::Failed(error.to_string())),
        };
        let size = body.len() as u64;
        let outcome = ctx
            .target_store
            .put_if_absent_with_metadata(&bucket, &key, body, &markers(&object.path, uuid))
            .await
            .map_err(target_error)?;
        let written = ctx
            .target_store
            .head(&bucket, &key)
            .await
            .map_err(target_error)?;
        if outcome == PutOutcome::AlreadyExists {
            // Someone else wrote this key between our HEAD and PUT.
            return Ok(match written {
                Some(meta) if markers_match(&meta.metadata, &object.path, uuid) => {
                    ObjectOutcome::RewrittenPresent(meta.size)
                }
                Some(meta) => conflict_with(meta.size),
                None => {
                    return Err(MigrateError::Target(format!(
                        "{target_location}: conditional write refused but no object exists"
                    )));
                }
            });
        }
        match written {
            Some(meta)
                if meta.size == size && markers_match(&meta.metadata, &object.path, uuid) => {}
            other => {
                return Err(MigrateError::Target(format!(
                    "{target_location}: after writing, size is {:?} (expected {size}) or the markers are missing",
                    other.map(|meta| meta.size)
                )));
            }
        }
        if let Some(journal) = &self.journal {
            journal.record(json!({
                "event": "rewrite",
                "table": plan.qualified_name(),
                "path": object.path,
                "target_path": target_location,
                "kind": object.kind,
                "source_bytes": object.size,
                "bytes": size,
            }))?;
        }
        let copied = self.copied.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(limit) = self.options.fail_after_objects
            && copied >= limit
        {
            return Err(MigrateError::InjectedFailure(limit));
        }
        Ok(ObjectOutcome::Rewritten(size))
    }

    /// The rewritten bytes of `object`, read-back checked where D8 requires it.
    async fn produce(
        &self,
        object: &PlannedObject,
        source: Bytes,
        target_location: &str,
        inputs: &RewriteInputs,
        timers: &Timers,
    ) -> std::result::Result<Bytes, RewriteError> {
        let mapping = &self.mapping;
        match object.kind {
            ObjectKind::DeleteFile | ObjectKind::DataFile => {
                rewrite_position_delete(source, mapping).map(Bytes::from)
            }
            ObjectKind::Manifest => {
                let entry = inputs.manifests.get(&object.path).ok_or_else(|| {
                    RewriteError::Invalid("manifest is in no planned manifest list".into())
                })?;
                let body = rewrite_manifest(
                    &source,
                    entry,
                    target_location,
                    mapping,
                    &inputs.position_delete_sizes,
                )
                .await?;
                let started = Instant::now();
                let checked = check_manifest(
                    &source,
                    &body,
                    entry,
                    mapping,
                    &inputs.position_delete_sizes,
                );
                timers
                    .readback_us
                    .fetch_add(elapsed_us(started), Ordering::SeqCst);
                checked.map(|()| body)
            }
            ObjectKind::ManifestList => {
                let snapshot = inputs.snapshots.get(&object.path).ok_or_else(|| {
                    RewriteError::Invalid("manifest list belongs to no snapshot".into())
                })?;
                let version = inputs.version;
                let body = rewrite_manifest_list(
                    &source,
                    version,
                    *snapshot,
                    target_location,
                    mapping,
                    &inputs.manifest_lengths,
                )
                .await?;
                let started = Instant::now();
                let checked =
                    check_manifest_list(&source, &body, version, mapping, &inputs.manifest_lengths);
                timers
                    .readback_us
                    .fetch_add(elapsed_us(started), Ordering::SeqCst);
                checked.map(|()| body)
            }
            ObjectKind::PreviousMetadata | ObjectKind::CurrentMetadata => {
                rewrite_metadata_json(&source, mapping).map(Bytes::from)
            }
            ObjectKind::Statistics | ObjectKind::PartitionStatistics => Err(RewriteError::Invalid(
                "statistics files are copied, not rewritten".into(),
            )),
        }
    }
}

fn outcome_name(outcome: &ObjectOutcome) -> &'static str {
    match outcome {
        ObjectOutcome::Present => "present",
        ObjectOutcome::Copied(_) => "copied",
        ObjectOutcome::WouldCopy(_) => "would-copy",
        ObjectOutcome::Conflict(_) => "conflict",
        ObjectOutcome::NotAttempted => "not-attempted",
        ObjectOutcome::RewrittenPresent(_) => "rewritten-present",
        ObjectOutcome::Rewritten(_) => "rewritten",
        ObjectOutcome::WouldRewrite => "would-rewrite",
        ObjectOutcome::Failed(_) => "failed",
        ObjectOutcome::Skipped(_) => "skipped",
    }
}
