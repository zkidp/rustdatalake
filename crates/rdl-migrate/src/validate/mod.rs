//! `rdl migrate validate` (docs/MIGRATION.md "校验", task card T28).
//!
//! Three cumulative levels per table: `metadata` (the target `loadTable` view
//! against the source metadata.json, through the plan's path mapping), `count`
//! (`count(*)` of the current and the most recent snapshots on both sides), and
//! `sample` (schema fingerprints, plus user queries run once on each side).
//!
//! Validation only reads: source metadata and data come from the source storage
//! (never through the metastore), target state from Lakekeeper and RustFS.
//! Any difference or read failure fails the table; tables the plan did not
//! migrate (blocked, skipped, filtered) are listed but never fail validation.

pub mod engine;
pub mod metadata;
pub mod sample;

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use datafusion::prelude::SessionContext;
use iceberg::{spec::TableMetadata, table::Table};
use rdl_bench::compare::{OrderMode, QueryStatus};
use rdl_common::Config;
use serde::{Deserialize, Serialize};

use crate::{
    error::{MigrateError, Result},
    plan::{Plan, TablePlan},
    store::{SourceStore, TargetReader, TargetStore},
    target::TargetCatalog,
};

use self::{
    engine::{SessionName, SourceAccess},
    metadata::{Mismatch, PathMapping},
};

/// Validation level; each level includes the ones before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Level {
    Metadata,
    Count,
    Sample,
}

impl Level {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Metadata => "metadata",
            Self::Count => "count",
            Self::Sample => "sample",
        }
    }

    /// The levels up to and including `self`.
    pub fn up_to(self) -> Vec<Self> {
        [Self::Metadata, Self::Count, Self::Sample]
            .into_iter()
            .filter(|level| *level <= self)
            .collect()
    }
}

/// A user query from `--queries FILE.sql` (one query per file).
#[derive(Clone, Debug)]
pub struct UserQuery {
    pub name: String,
    pub sql: String,
}

#[derive(Clone, Debug)]
pub struct ValidateOptions {
    pub level: Level,
    /// `--snapshots N`: also count the N most recent snapshots.
    pub snapshots: usize,
    pub queries: Vec<UserQuery>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CheckStatus {
    Pass,
    /// Both sides were read and differ.
    Fail,
    /// A side could not be read (missing or unreadable object, catalog error).
    Error,
}

impl CheckStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
            Self::Error => "error",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LevelResult {
    pub level: Level,
    pub status: CheckStatus,
    pub elapsed_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mismatches: Vec<Mismatch>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

impl LevelResult {
    fn new(level: Level) -> Self {
        Self {
            level,
            status: CheckStatus::Pass,
            elapsed_ms: 0,
            mismatches: Vec::new(),
            errors: Vec::new(),
            notes: Vec::new(),
        }
    }

    fn finish(mut self, started: Instant) -> Self {
        self.elapsed_ms = elapsed_ms(started);
        self.status = if !self.errors.is_empty() {
            CheckStatus::Error
        } else if !self.mismatches.is_empty() {
            CheckStatus::Fail
        } else {
            CheckStatus::Pass
        };
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableValidation {
    pub database: String,
    pub table: String,
    pub plan_status: String,
    /// `warehouse.namespace.table` on the target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// `false` for tables the plan did not migrate; they have no levels.
    pub validated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub levels: Vec<LevelResult>,
}

impl TableValidation {
    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }

    pub fn passed(&self) -> bool {
        self.levels
            .iter()
            .all(|level| level.status == CheckStatus::Pass)
    }

    fn level_mut(&mut self, level: Level) -> Option<&mut LevelResult> {
        self.levels.iter_mut().find(|result| result.level == level)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryValidation {
    pub name: String,
    pub status: CheckStatus,
    /// `ordered` when the outer query has ORDER BY, else `unordered`.
    pub order: String,
    pub elapsed_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_rows: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_rows: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationReport {
    pub plan: String,
    pub level: Level,
    pub snapshots: usize,
    pub started_at_unix_ms: u64,
    pub elapsed_ms: u64,
    /// Total time per level over all tables (user queries count as `sample`).
    pub level_elapsed_ms: BTreeMap<String, u64>,
    pub passed: bool,
    pub tables: Vec<TableValidation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queries: Vec<QueryValidation>,
}

impl ValidationReport {
    /// `0` when everything validated passed, `1` otherwise.
    pub fn exit_code(&self) -> u8 {
        if self.passed { 0 } else { 1 }
    }
}

/// Validation report path for a plan file: `<plan>.validation.json`.
pub fn validation_path(plan: &Path) -> PathBuf {
    let mut name = plan.as_os_str().to_owned();
    name.push(".validation.json");
    PathBuf::from(name)
}

/// Everything validation reads from.
pub struct ValidateContext<'a> {
    /// Source storage, for metadata, manifest lists and manifests.
    pub source_store: &'a dyn SourceStore,
    /// Source storage access for the iceberg FileIO.
    pub source_access: SourceAccess<'a>,
    pub target_store: &'a dyn TargetStore,
    pub catalog: &'a dyn TargetCatalog,
    /// The `rdl` configuration for a warehouse (namespace left at the default).
    pub config_for: &'a (dyn Fn(&str) -> std::result::Result<Config, String> + Sync),
    /// Default catalog and schema for unqualified names, as in `rdl sql`
    /// (`RDL_WAREHOUSE`, `RDL_NAMESPACE`).
    pub default_warehouse: String,
    pub default_namespace: String,
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Per-table state carried between levels.
struct Work<'p> {
    plan: &'p TablePlan,
    result: TableValidation,
    name: SessionName,
    source_location: String,
    source_metadata: Option<TableMetadata>,
    source_table: Option<Table>,
    target_table: Option<Table>,
}

/// Validate every migrated table of `plan` up to `options.level`.
pub async fn validate_plan(
    ctx: &ValidateContext<'_>,
    plan: &Plan,
    plan_path: &Path,
    options: &ValidateOptions,
) -> Result<ValidationReport> {
    let started = Instant::now();
    let started_at_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0);
    let mapping = PathMapping::new(&plan.mappings);
    let levels = options.level.up_to();
    let mut level_elapsed: BTreeMap<String, u64> = BTreeMap::new();

    let mut skipped = Vec::new();
    let mut work = Vec::new();
    for table in &plan.tables {
        let mut result = TableValidation {
            database: table.database.clone(),
            table: table.table.clone(),
            plan_status: table.status.as_str().to_owned(),
            target: table.target.as_ref().map(|target| {
                format!("{}.{}.{}", target.warehouse, target.namespace, target.table)
            }),
            validated: false,
            reason: table.reason.clone(),
            levels: Vec::new(),
        };
        let (true, Some(target), Some(location)) = (
            table.status.is_migratable(),
            table.target.as_ref(),
            table.source_metadata_location.as_ref(),
        ) else {
            skipped.push(result);
            continue;
        };
        result.validated = true;
        work.push(Work {
            plan: table,
            result,
            name: SessionName {
                warehouse: target.warehouse.clone(),
                namespace: target.namespace.clone(),
                table: target.table.clone(),
            },
            source_location: location.clone(),
            source_metadata: None,
            source_table: None,
            target_table: None,
        });
    }

    for item in &mut work {
        if levels.contains(&Level::Metadata) {
            let result = check_metadata(ctx, item, &mapping).await?;
            *level_elapsed.entry("metadata".into()).or_default() += result.elapsed_ms;
            item.result.levels.push(result);
        }
        if levels.contains(&Level::Count) {
            let result = check_count(ctx, item, options.snapshots).await;
            *level_elapsed.entry("count".into()).or_default() += result.elapsed_ms;
            item.result.levels.push(result);
        }
    }

    let mut queries = Vec::new();
    if levels.contains(&Level::Sample) {
        let sample_started = Instant::now();
        queries = check_sample(ctx, &mut work, &options.queries).await;
        *level_elapsed.entry("sample".into()).or_default() += elapsed_ms(sample_started);
    }

    let mut tables: Vec<TableValidation> = work.into_iter().map(|item| item.result).collect();
    let passed = tables.iter().all(TableValidation::passed)
        && queries
            .iter()
            .all(|query: &QueryValidation| query.status == CheckStatus::Pass);
    tables.extend(skipped);
    tables.sort_by(|a, b| (&a.database, &a.table).cmp(&(&b.database, &b.table)));
    Ok(ValidationReport {
        plan: plan_path.display().to_string(),
        level: options.level,
        snapshots: options.snapshots,
        started_at_unix_ms,
        elapsed_ms: elapsed_ms(started),
        level_elapsed_ms: level_elapsed,
        passed,
        tables,
        queries,
    })
}

async fn check_metadata(
    ctx: &ValidateContext<'_>,
    item: &mut Work<'_>,
    mapping: &PathMapping,
) -> Result<LevelResult> {
    let started = Instant::now();
    let mut result = LevelResult::new(Level::Metadata);
    let source = match metadata::read_metadata(ctx.source_store, &item.source_location).await {
        Ok(source) => Some(source),
        Err(error) => {
            result.errors.push(format!("source: {error}"));
            None
        }
    };
    let warehouse = ctx.catalog.warehouse(&item.name.warehouse).await?;
    let loaded = match &warehouse {
        Some(info) => {
            ctx.catalog
                .load_table_metadata(&info.id, &item.name.namespace, &item.name.table)
                .await?
        }
        None => None,
    };
    let target = match loaded {
        None => {
            result.errors.push(format!(
                "target: table {}.{}.{} is not registered",
                item.name.warehouse, item.name.namespace, item.name.table
            ));
            None
        }
        Some(loaded) => match serde_json::from_value::<TableMetadata>(loaded.metadata) {
            Ok(metadata) => Some((loaded.metadata_location, metadata)),
            Err(error) => {
                result
                    .errors
                    .push(format!("target: cannot parse loadTable metadata: {error}"));
                None
            }
        },
    };
    if let (Some(source), Some((target_location, target))) = (&source, &target) {
        result.mismatches = metadata::compare_metadata(
            &item.source_location,
            source,
            target_location.as_deref(),
            target,
            mapping,
        );
        let reader = TargetReader(ctx.target_store);
        let (source_files, target_files) = futures::join!(
            metadata::live_files(ctx.source_store, source),
            metadata::live_files(&reader, target),
        );
        match (source_files, target_files) {
            (Ok(source_files), Ok(target_files)) => {
                result
                    .notes
                    .push(format!("{} live files", source_files.len()));
                result.mismatches.extend(metadata::compare_files(
                    &source_files,
                    &target_files,
                    mapping,
                ));
            }
            (source_files, target_files) => {
                if let Err(error) = source_files {
                    result.errors.push(format!("source: {error}"));
                }
                if let Err(error) = target_files {
                    result.errors.push(format!("target: {error}"));
                }
            }
        }
    }
    item.source_metadata = source.or_else(|| target.map(|(_, metadata)| metadata));
    Ok(result.finish(started))
}

async fn check_count(
    ctx: &ValidateContext<'_>,
    item: &mut Work<'_>,
    snapshots: usize,
) -> LevelResult {
    let started = Instant::now();
    let mut result = LevelResult::new(Level::Count);
    let source = engine::open_source_table(
        &item.source_location,
        &item.plan.database,
        &item.plan.table,
        &ctx.source_access,
    )
    .await;
    let target = match (ctx.config_for)(&item.name.warehouse) {
        Ok(config) => {
            engine::load_target_table(&config, &item.name.namespace, &item.name.table).await
        }
        Err(error) => Err(format!("target: {error}")),
    };
    match &source {
        Ok(table) => item.source_table = Some(table.clone()),
        Err(error) => result.errors.push(error.clone()),
    }
    match &target {
        Ok(table) => item.target_table = Some(table.clone()),
        Err(error) => result.errors.push(error.clone()),
    }
    let (Ok(source), Ok(target)) = (source, target) else {
        return result.finish(started);
    };
    let ids = metadata::snapshots_to_count(source.metadata(), snapshots);
    if ids.is_empty() {
        result.notes.push("table has no snapshots".into());
    }
    for id in ids {
        let (source_rows, target_rows) = futures::join!(
            engine::count_rows(&source, id),
            engine::count_rows(&target, id)
        );
        match (source_rows, target_rows) {
            (Ok(source_rows), Ok(target_rows)) => {
                result
                    .notes
                    .push(format!("snapshot {id}: {source_rows} rows"));
                if source_rows != target_rows {
                    result.mismatches.push(Mismatch {
                        item: format!("snapshot {id} count(*)"),
                        source: source_rows.to_string(),
                        target: target_rows.to_string(),
                    });
                }
            }
            (source_rows, target_rows) => {
                if let Err(error) = source_rows {
                    result
                        .errors
                        .push(format!("source: snapshot {id} count(*): {error}"));
                }
                if let Err(error) = target_rows {
                    result
                        .errors
                        .push(format!("target: snapshot {id} count(*): {error}"));
                }
            }
        }
    }
    result.finish(started)
}

/// Run `sql` on both sessions and compare.
async fn run_both(
    source: &SessionContext,
    target: &SessionContext,
    sql: &str,
    order: OrderMode,
) -> (CheckStatus, Option<String>, Option<usize>, Option<usize>) {
    let (source_result, target_result) = futures::join!(
        rdl_sql::run_query(source, sql),
        rdl_sql::run_query(target, sql)
    );
    match (source_result, target_result) {
        (Ok(source_result), Ok(target_result)) => {
            let rows = |batches: &[datafusion::arrow::record_batch::RecordBatch]| {
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
            };
            let (source_rows, target_rows) =
                (rows(&source_result.batches), rows(&target_result.batches));
            match sample::compare_batches(&source_result.batches, &target_result.batches, order) {
                QueryStatus::Match => (
                    CheckStatus::Pass,
                    None,
                    Some(source_rows),
                    Some(target_rows),
                ),
                QueryStatus::Fail { error } => (
                    CheckStatus::Error,
                    Some(error),
                    Some(source_rows),
                    Some(target_rows),
                ),
                mismatch => (
                    CheckStatus::Fail,
                    Some(mismatch.to_string()),
                    Some(source_rows),
                    Some(target_rows),
                ),
            }
        }
        (source_result, target_result) => {
            let mut errors = Vec::new();
            if let Err(error) = source_result {
                errors.push(format!("source: {error}"));
            }
            if let Err(error) = target_result {
                errors.push(format!("target: {error}"));
            }
            (CheckStatus::Error, Some(errors.join("; ")), None, None)
        }
    }
}

async fn check_sample(
    ctx: &ValidateContext<'_>,
    work: &mut [Work<'_>],
    queries: &[UserQuery],
) -> Vec<QueryValidation> {
    let setup_started = Instant::now();
    let source_tables: Vec<(SessionName, Table)> = work
        .iter()
        .filter_map(|item| {
            item.source_table
                .clone()
                .map(|table| (item.name.clone(), table))
        })
        .collect();
    let mut warehouses: Vec<String> = work
        .iter()
        .map(|item| item.name.warehouse.clone())
        .collect();
    warehouses.sort();
    warehouses.dedup();
    let (source, target) = futures::join!(
        engine::source_session(
            &ctx.default_warehouse,
            &ctx.default_namespace,
            &source_tables
        ),
        engine::target_session(&ctx.default_warehouse, &warehouses, ctx.config_for),
    );
    let setup_ms = elapsed_ms(setup_started);
    let sessions = match (source, target) {
        (Ok(source), Ok(target)) => Ok((source, target)),
        (source, target) => {
            let mut errors = Vec::new();
            if let Err(error) = source {
                errors.push(format!("source session: {error}"));
            }
            if let Err(error) = target {
                errors.push(format!("target session: {error}"));
            }
            Err(errors.join("; "))
        }
    };

    for item in work.iter_mut() {
        let started = Instant::now();
        let mut result = LevelResult::new(Level::Sample);
        match (&sessions, &item.source_metadata, &item.source_table) {
            (Err(error), _, _) => result.errors.push(error.clone()),
            (_, _, None) => result
                .errors
                .push("source: table could not be opened (see count)".into()),
            (Ok((source, target)), Some(metadata), Some(_)) => {
                let fingerprint = sample::fingerprint_query(
                    &sample::table_reference(
                        &item.name.warehouse,
                        &item.name.namespace,
                        &item.name.table,
                    ),
                    metadata.current_schema(),
                );
                if !fingerprint.skipped_columns.is_empty() {
                    result.notes.push(format!(
                        "nested columns not fingerprinted: {}",
                        fingerprint.skipped_columns.join(", ")
                    ));
                }
                let (status, detail, _, _) =
                    run_both(source, target, &fingerprint.sql, OrderMode::Unordered).await;
                match status {
                    CheckStatus::Pass => {}
                    CheckStatus::Fail => result.mismatches.push(Mismatch {
                        item: "fingerprint".into(),
                        source: fingerprint.sql.clone(),
                        target: detail.unwrap_or_default(),
                    }),
                    CheckStatus::Error => result
                        .errors
                        .push(format!("fingerprint: {}", detail.unwrap_or_default())),
                }
            }
            (Ok(_), None, Some(_)) => result.errors.push("no metadata to fingerprint".into()),
        }
        let result = result.finish(started);
        if let Some(existing) = item.result.level_mut(Level::Sample) {
            *existing = result;
        } else {
            item.result.levels.push(result);
        }
    }

    let mut out = Vec::new();
    for query in queries {
        let started = Instant::now();
        let order = sample::order_mode(&query.sql);
        let (status, detail, source_rows, target_rows) = match &sessions {
            Ok((source, target)) => run_both(source, target, &query.sql, order).await,
            Err(error) => (CheckStatus::Error, Some(error.clone()), None, None),
        };
        out.push(QueryValidation {
            name: query.name.clone(),
            status,
            order: match order {
                OrderMode::Ordered => "ordered",
                OrderMode::Unordered => "unordered",
            }
            .into(),
            elapsed_ms: elapsed_ms(started) + if out.is_empty() { setup_ms } else { 0 },
            source_rows,
            target_rows,
            detail,
        });
    }
    out
}

/// Write the report next to the plan.
pub fn write_report(report: &ValidationReport, plan: &Path) -> Result<PathBuf> {
    let path = validation_path(plan);
    let json = serde_json::to_string_pretty(report).map_err(|error| MigrateError::Io {
        path: path.clone(),
        source: std::io::Error::other(error),
    })?;
    std::fs::write(&path, format!("{json}\n")).map_err(|source| MigrateError::Io {
        path: path.clone(),
        source,
    })?;
    Ok(path)
}

#[cfg(test)]
mod tests;
