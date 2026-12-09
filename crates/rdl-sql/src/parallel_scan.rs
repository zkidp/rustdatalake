use std::{
    collections::HashMap,
    fmt,
    pin::Pin,
    sync::{Arc, RwLock},
};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::{Array, ArrayRef, RecordBatch, RecordBatchOptions},
        datatypes::{Field, SchemaRef as ArrowSchemaRef},
    },
    catalog::{CatalogProvider, SchemaProvider, Session},
    common::{ColumnStatistics, DataFusionError, Statistics, stats::Precision},
    datasource::{TableProvider, TableType},
    error::Result as DFResult,
    execution::{SendableRecordBatchStream, TaskContext},
    functions_aggregate::min_max::{MaxAccumulator, MinAccumulator},
    logical_expr::{Accumulator, Expr, TableProviderFilterPushDown, dml::InsertOp},
    parquet::{
        arrow::{
            PARQUET_FIELD_ID_META_KEY, ParquetRecordBatchStreamBuilder, ProjectionMask,
            arrow_reader::{
                ArrowReaderMetadata, ArrowReaderOptions, statistics::StatisticsConverter,
            },
        },
        file::metadata::{ParquetMetaData, RowGroupMetaData},
    },
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet},
        stream::RecordBatchStreamAdapter,
    },
};
use futures::{Stream, StreamExt, TryStreamExt};
use iceberg::{
    Catalog, NamespaceIdent, TableIdent,
    arrow::ArrowFileReader,
    io::{FileIO, FileMetadata},
    spec::{DataFileFormat, Schema as IcebergSchema},
    table::Table,
};
use iceberg_datafusion::IcebergCatalogProvider;
use tracing::debug;

const MAX_CACHED_FOOTERS: usize = 4_096;

type FooterCacheKey = (String, u64);

#[derive(Debug, Default)]
struct FooterCache {
    entries: RwLock<HashMap<FooterCacheKey, Arc<ArrowReaderMetadata>>>,
}

impl FooterCache {
    fn get(&self, key: &FooterCacheKey) -> Option<Arc<ArrowReaderMetadata>> {
        self.entries
            .read()
            .ok()
            .and_then(|guard| guard.get(key).cloned())
    }

    fn insert(&self, key: FooterCacheKey, value: Arc<ArrowReaderMetadata>) {
        if let Ok(mut guard) = self.entries.write() {
            if guard.len() >= MAX_CACHED_FOOTERS && !guard.contains_key(&key) {
                guard.clear();
            }
            guard.insert(key, value);
        }
    }
}

/// Wraps `IcebergCatalogProvider` to serve Iceberg tables through [`ParallelIcebergTableProvider`],
/// enabling multi-partition parallel Parquet scanning planned strictly from Iceberg's current
/// snapshot (`TableScan::plan_files()`), with automatic fallback to `IcebergTableScan`.
#[derive(Debug)]
pub(crate) struct ParallelIcebergCatalogProvider {
    inner: Arc<IcebergCatalogProvider>,
    catalog: Arc<dyn Catalog>,
    footer_cache: Arc<FooterCache>,
}

impl ParallelIcebergCatalogProvider {
    pub(crate) async fn try_new(catalog: Arc<dyn Catalog>) -> iceberg::Result<Self> {
        let inner = IcebergCatalogProvider::try_new(catalog.clone()).await?;
        Ok(Self {
            inner: Arc::new(inner),
            catalog,
            footer_cache: Arc::new(FooterCache::default()),
        })
    }
}

impl CatalogProvider for ParallelIcebergCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        self.inner.schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let inner = self.inner.schema(name)?;
        Some(Arc::new(ParallelIcebergSchemaProvider {
            inner,
            catalog: self.catalog.clone(),
            namespace: NamespaceIdent::new(name.to_owned()),
            footer_cache: self.footer_cache.clone(),
        }))
    }
}

#[derive(Debug)]
struct ParallelIcebergSchemaProvider {
    inner: Arc<dyn SchemaProvider>,
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
    footer_cache: Arc<FooterCache>,
}

#[async_trait]
impl SchemaProvider for ParallelIcebergSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        self.inner.table_names()
    }

    fn table_exist(&self, name: &str) -> bool {
        self.inner.table_exist(name)
    }

    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        let Some(inner) = self.inner.table(name).await? else {
            return Ok(None);
        };
        // Metadata tables (e.g. `orders$snapshots`) stay on upstream IcebergMetadataTableProvider.
        if name.contains('$') {
            return Ok(Some(inner));
        }
        Ok(Some(Arc::new(ParallelIcebergTableProvider {
            inner,
            catalog: self.catalog.clone(),
            table_ident: TableIdent::new(self.namespace.clone(), name.to_owned()),
            footer_cache: self.footer_cache.clone(),
        })))
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> DFResult<Option<Arc<dyn TableProvider>>> {
        self.inner.register_table(name, table)
    }

    fn deregister_table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        self.inner.deregister_table(name)
    }
}

#[derive(Debug)]
struct ParallelIcebergTableProvider {
    inner: Arc<dyn TableProvider>,
    catalog: Arc<dyn Catalog>,
    table_ident: TableIdent,
    footer_cache: Arc<FooterCache>,
}

#[async_trait]
impl TableProvider for ParallelIcebergTableProvider {
    fn schema(&self) -> ArrowSchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        // Always return Inexact so DataFusion retains FilterExec above our scan,
        // preserving exact filtering semantics when skipping two-phase Parquet RowFilter.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let table = self
            .catalog
            .load_table(&self.table_ident)
            .await
            .map_err(to_df_err)?;

        match self
            .try_build_parallel_scan(state, &table, projection, limit)
            .await?
        {
            Some(plan) => Ok(plan),
            None => self.inner.scan(state, projection, filters, limit).await,
        }
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.inner.insert_into(state, input, insert_op).await
    }
}

impl ParallelIcebergTableProvider {
    async fn try_build_parallel_scan(
        &self,
        state: &dyn Session,
        table: &Table,
        projection: Option<&Vec<usize>>,
        limit: Option<usize>,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if table.metadata().current_snapshot().is_none() {
            debug!(
                table = %self.table_ident,
                "falling back to IcebergTableScan: table has no current snapshot"
            );
            return Ok(None);
        }

        let table_arrow_schema = self.schema();
        let iceberg_schema = table.metadata().current_schema();
        if !table_schema_supports_direct_read(&table_arrow_schema, iceberg_schema) {
            debug!(
                table = %self.table_ident,
                "falling back to IcebergTableScan: table schema has nested fields or differs from cached schema"
            );
            return Ok(None);
        }

        // Plan files strictly from Iceberg's current snapshot metadata.
        let scan = table.scan().select_all().build().map_err(to_df_err)?;
        let tasks: Vec<_> = scan
            .plan_files()
            .await
            .map_err(to_df_err)?
            .try_collect()
            .await
            .map_err(to_df_err)?;

        if tasks.is_empty() {
            debug!(
                table = %self.table_ident,
                "falling back to IcebergTableScan: current snapshot has no data files"
            );
            return Ok(None);
        }

        for task in &tasks {
            if !task.deletes().is_empty() {
                debug!(
                    table = %self.table_ident,
                    file = task.data_file_path(),
                    deletes = task.deletes().len(),
                    "falling back to IcebergTableScan: delete files present"
                );
                return Ok(None);
            }
            if task.data_file_format() != DataFileFormat::Parquet {
                debug!(
                    table = %self.table_ident,
                    file = task.data_file_path(),
                    format = ?task.data_file_format(),
                    "falling back to IcebergTableScan: non-Parquet data file"
                );
                return Ok(None);
            }
            if task.start() != 0
                || (task.length() != 0 && task.length() != task.file_size_in_bytes())
            {
                debug!(
                    table = %self.table_ident,
                    file = task.data_file_path(),
                    start = task.start(),
                    length = task.length(),
                    "falling back to IcebergTableScan: pre-split FileScanTask byte range"
                );
                return Ok(None);
            }
        }

        let file_io = table.file_io();
        let mut planned_files = Vec::with_capacity(tasks.len());
        let mut all_row_groups: Vec<(usize, usize)> = Vec::new();

        for (file_idx, task) in tasks.iter().enumerate() {
            let file_path = task.data_file_path().to_owned();
            let file_size = task.file_size_in_bytes();
            let metadata =
                load_or_fetch_footer(&self.footer_cache, file_io, &file_path, file_size).await?;

            if !file_schema_matches_table(metadata.schema(), &table_arrow_schema, iceberg_schema) {
                debug!(
                    table = %self.table_ident,
                    file = %file_path,
                    "falling back to IcebergTableScan: file schema diverges from current table schema (field-id mapping required)"
                );
                return Ok(None);
            }

            let num_rgs = metadata.metadata().num_row_groups();
            for rg_idx in 0..num_rgs {
                all_row_groups.push((file_idx, rg_idx));
            }
            planned_files.push(PlannedFile {
                file_path,
                file_size,
                record_count: task.record_count(),
                has_deletes: !task.deletes().is_empty(),
                metadata,
            });
        }

        if all_row_groups.is_empty() {
            debug!(
                table = %self.table_ident,
                "falling back to IcebergTableScan: data files contain zero row groups"
            );
            return Ok(None);
        }

        let target_partitions = state.config().target_partitions().max(1);
        let partitions = distribute_row_groups(&planned_files, &all_row_groups, target_partitions);
        let file_stats: Vec<DataFileStats> =
            planned_files.iter().map(DataFileStats::from).collect();

        let requested_indices: Vec<usize> = match projection {
            Some(indices) => indices.clone(),
            None => (0..table_arrow_schema.fields().len()).collect(),
        };
        let output_schema = Arc::new(table_arrow_schema.project(&requested_indices)?);
        let projection_names: Vec<String> = requested_indices
            .iter()
            .map(|&idx| table_arrow_schema.field(idx).name().clone())
            .collect();

        let mut sorted_unique_roots = requested_indices.clone();
        sorted_unique_roots.sort_unstable();
        sorted_unique_roots.dedup();
        let mut reorder_map = Vec::with_capacity(requested_indices.len());
        for idx in &requested_indices {
            let pos = sorted_unique_roots
                .binary_search(idx)
                .map_err(|_| DataFusionError::Internal("projected column missing".into()))?;
            reorder_map.push(pos);
        }

        let exec = ParallelIcebergScanExec::new(
            self.table_ident.to_string(),
            file_io.clone(),
            output_schema,
            projection_names,
            sorted_unique_roots,
            reorder_map,
            partitions,
            &file_stats,
            all_row_groups.len(),
            limit,
        );

        Ok(Some(Arc::new(exec)))
    }
}

struct PlannedFile {
    file_path: String,
    file_size: u64,
    /// `record_count` of the data file from the Iceberg manifest entry.
    record_count: Option<u64>,
    /// Whether Iceberg planned delete files against this data file.
    has_deletes: bool,
    metadata: Arc<ArrowReaderMetadata>,
}

#[derive(Clone)]
struct PartitionFileSlice {
    file_path: String,
    file_size: u64,
    /// Whether Iceberg planned delete files against this data file.
    has_deletes: bool,
    metadata: Arc<ArrowReaderMetadata>,
    row_groups: Vec<usize>,
}

/// Per-data-file inputs to the scan's table-level statistics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DataFileStats {
    /// `record_count` from the Iceberg manifest entry.
    record_count: Option<u64>,
    /// Row count summed over the Parquet footer's row groups (fallback for `record_count`).
    footer_rows: u64,
    /// `file_size_in_bytes` from the Iceberg manifest entry.
    file_size_in_bytes: u64,
    has_deletes: bool,
}

impl From<&PlannedFile> for DataFileStats {
    fn from(file: &PlannedFile) -> Self {
        let footer_rows = file
            .metadata
            .metadata()
            .row_groups()
            .iter()
            .map(|rg| u64::try_from(rg.num_rows()).unwrap_or(0))
            .sum();
        Self {
            record_count: file.record_count,
            footer_rows,
            file_size_in_bytes: file.file_size,
            has_deletes: file.has_deletes,
        }
    }
}

fn to_usize(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

/// Rows are exact only when no delete file can remove any of them; bytes are always an estimate
/// (Parquet bytes on storage, not the decoded Arrow size DataFusion's `total_byte_size` describes).
fn rows_bytes_statistics(
    rows: u64,
    bytes: u64,
    rows_exact: bool,
    schema: &ArrowSchemaRef,
) -> Statistics {
    let rows = to_usize(rows);
    Statistics {
        num_rows: if rows_exact {
            Precision::Exact(rows)
        } else {
            Precision::Inexact(rows)
        },
        total_byte_size: Precision::Inexact(to_usize(bytes)),
        column_statistics: Statistics::unknown_column(schema),
    }
}

/// Cap statistics at what a per-partition `limit` can emit; the result is always inexact.
fn cap_statistics_at_limit(
    stats: Statistics,
    limit: Option<usize>,
    partitions: usize,
) -> Statistics {
    let Some(limit) = limit else {
        return stats;
    };
    let cap = limit.saturating_mul(partitions.max(1));
    let rows = stats.num_rows.get_value().copied();
    let num_rows = rows.map_or(Precision::Inexact(cap), |r| Precision::Inexact(r.min(cap)));
    let total_byte_size = match (rows, stats.total_byte_size.get_value().copied()) {
        (Some(r), Some(b)) if r > cap && r > 0 => {
            Precision::Inexact(((b as f64) * (cap as f64) / (r as f64)) as usize)
        }
        (_, Some(b)) => Precision::Inexact(b),
        (_, None) => Precision::Absent,
    };
    Statistics {
        num_rows,
        total_byte_size,
        column_statistics: stats.column_statistics,
    }
}

/// Table-level statistics of a scan: rows = sum of the selected data files' `record_count`
/// (Parquet footer rows when the manifest has none), bytes = sum of `file_size_in_bytes`.
fn table_statistics(
    files: &[DataFileStats],
    schema: &ArrowSchemaRef,
    limit: Option<usize>,
    partitions: usize,
) -> Statistics {
    let rows: u64 = files
        .iter()
        .map(|f| f.record_count.unwrap_or(f.footer_rows))
        .sum();
    let bytes: u64 = files.iter().map(|f| f.file_size_in_bytes).sum();
    let exact = !files.iter().any(|f| f.has_deletes);
    cap_statistics_at_limit(
        rows_bytes_statistics(rows, bytes, exact, schema),
        limit,
        partitions,
    )
}

/// Inexact `1/partitions` share of whole-scan statistics.
fn even_share(stats: &Statistics, partitions: usize) -> Statistics {
    let n = partitions.max(1);
    let share = |p: &Precision<usize>| {
        p.get_value()
            .map_or(Precision::Absent, |v| Precision::Inexact(v.div_ceil(n)))
    };
    Statistics {
        num_rows: share(&stats.num_rows),
        total_byte_size: share(&stats.total_byte_size),
        column_statistics: stats
            .column_statistics
            .iter()
            .map(|_| datafusion::common::ColumnStatistics::new_unknown())
            .collect(),
    }
}

/// Per-column `min` / `max` / `null_count` over the row groups of `slices`, from the Parquet
/// footers the scan already holds. Bounds and null counts are reported as inexact; a column
/// whose bounds are missing in any row group (no statistics, or an all-null row group) gets no
/// bounds. Without bounds DataFusion takes every join key as all-distinct and estimates the
/// output of a join with a large input at a handful of rows, which then lands on a build side.
fn column_statistics_of(
    slices: &[PartitionFileSlice],
    schema: &ArrowSchemaRef,
) -> Vec<ColumnStatistics> {
    schema
        .fields()
        .iter()
        .map(|field| {
            column_statistics_for(field, slices).unwrap_or_else(ColumnStatistics::new_unknown)
        })
        .collect()
}

fn column_statistics_for(field: &Field, slices: &[PartitionFileSlice]) -> Option<ColumnStatistics> {
    let mut min_acc = MinAccumulator::try_new(field.data_type()).ok()?;
    let mut max_acc = MaxAccumulator::try_new(field.data_type()).ok()?;
    let mut bounds_known = true;
    let mut nulls = 0u64;
    let mut nulls_known = true;
    for slice in slices {
        let meta = slice.metadata.metadata();
        let converter = StatisticsConverter::try_new(
            field.name(),
            slice.metadata.schema(),
            meta.file_metadata().schema_descr(),
        )
        .ok()?;
        let row_groups: Vec<&RowGroupMetaData> = slice
            .row_groups
            .iter()
            .filter_map(|&i| meta.row_groups().get(i))
            .collect();
        if row_groups.len() != slice.row_groups.len() {
            return None;
        }
        let mins = converter.row_group_mins(row_groups.iter().copied()).ok()?;
        let maxes = converter.row_group_maxes(row_groups.iter().copied()).ok()?;
        if mins.null_count() > 0 || maxes.null_count() > 0 {
            bounds_known = false;
        } else if bounds_known {
            min_acc.update_batch(&[mins]).ok()?;
            max_acc.update_batch(&[maxes]).ok()?;
        }
        let null_counts = converter
            .row_group_null_counts(row_groups.iter().copied())
            .ok()?;
        if null_counts.null_count() > 0 {
            nulls_known = false;
        } else {
            nulls = nulls.saturating_add(null_counts.values().iter().sum::<u64>());
        }
    }
    let (min_value, max_value) = match (bounds_known, min_acc.evaluate(), max_acc.evaluate()) {
        (true, Ok(min), Ok(max)) if !min.is_null() && !max.is_null() => {
            (Precision::Inexact(min), Precision::Inexact(max))
        }
        _ => (Precision::Absent, Precision::Absent),
    };
    Some(ColumnStatistics {
        null_count: if nulls_known {
            Precision::Inexact(to_usize(nulls))
        } else {
            Precision::Absent
        },
        min_value,
        max_value,
        sum_value: Precision::Absent,
        distinct_count: Precision::Absent,
        byte_size: Precision::Absent,
    })
}

/// Statistics of one output partition, summed over the row groups assigned to it
/// (footer `num_rows` and `compressed_size`).
fn partition_statistics_of(
    slices: &[PartitionFileSlice],
    schema: &ArrowSchemaRef,
    limit: Option<usize>,
) -> Statistics {
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut exact = true;
    for slice in slices {
        exact &= !slice.has_deletes;
        let meta = slice.metadata.metadata();
        for &rg_idx in &slice.row_groups {
            if rg_idx >= meta.num_row_groups() {
                exact = false;
                continue;
            }
            let rg = meta.row_group(rg_idx);
            rows = rows.saturating_add(u64::try_from(rg.num_rows()).unwrap_or(0));
            bytes = bytes.saturating_add(u64::try_from(rg.compressed_size()).unwrap_or(0));
        }
    }
    let mut stats = rows_bytes_statistics(rows, bytes, exact, schema);
    stats.column_statistics = column_statistics_of(slices, schema);
    cap_statistics_at_limit(stats, limit, 1)
}

impl fmt::Debug for PartitionFileSlice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionFileSlice")
            .field("file_path", &self.file_path)
            .field("file_size", &self.file_size)
            .field("row_groups", &self.row_groups)
            .finish()
    }
}

fn distribute_row_groups(
    files: &[PlannedFile],
    all_row_groups: &[(usize, usize)],
    target_partitions: usize,
) -> Vec<Vec<PartitionFileSlice>> {
    let total_rgs = all_row_groups.len();
    let num_partitions = target_partitions.max(1).min(total_rgs).max(1);
    let base = total_rgs / num_partitions;
    let remainder = total_rgs % num_partitions;

    let mut partitions = Vec::with_capacity(num_partitions);
    let mut cursor = 0usize;
    for p in 0..num_partitions {
        let count = base + usize::from(p < remainder);
        let chunk = &all_row_groups[cursor..cursor + count];
        cursor += count;

        let mut slices: Vec<PartitionFileSlice> = Vec::new();
        for &(file_idx, rg_idx) in chunk {
            let file = &files[file_idx];
            if let Some(last) = slices.last_mut()
                && last.file_path == file.file_path
            {
                last.row_groups.push(rg_idx);
                continue;
            }
            slices.push(PartitionFileSlice {
                file_path: file.file_path.clone(),
                file_size: file.file_size,
                has_deletes: file.has_deletes,
                metadata: file.metadata.clone(),
                row_groups: vec![rg_idx],
            });
        }
        partitions.push(slices);
    }
    partitions
}

async fn load_or_fetch_footer(
    cache: &FooterCache,
    file_io: &FileIO,
    file_path: &str,
    file_size: u64,
) -> DFResult<Arc<ArrowReaderMetadata>> {
    let key = (file_path.to_owned(), file_size);
    if let Some(cached) = cache.get(&key) {
        return Ok(cached);
    }
    let input = file_io.new_input(file_path).map_err(to_df_err)?;
    let file_read = input.reader().await.map_err(to_df_err)?;
    let mut reader = ArrowFileReader::new(FileMetadata { size: file_size }, file_read);
    let metadata = ArrowReaderMetadata::load_async(&mut reader, ArrowReaderOptions::new())
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    let arc = Arc::new(metadata);
    cache.insert(key, arc.clone());
    Ok(arc)
}

fn table_schema_supports_direct_read(
    table_arrow_schema: &ArrowSchemaRef,
    iceberg_schema: &IcebergSchema,
) -> bool {
    let iceberg_fields = iceberg_schema.as_struct().fields();
    if table_arrow_schema.fields().len() != iceberg_fields.len() {
        return false;
    }
    for (arrow_field, iceberg_field) in table_arrow_schema.fields().iter().zip(iceberg_fields) {
        if arrow_field.data_type().is_nested() {
            return false;
        }
        if arrow_field.name() != &iceberg_field.name {
            return false;
        }
        if arrow_field.is_nullable() != !iceberg_field.required {
            return false;
        }
    }
    true
}

fn file_schema_matches_table(
    file_arrow_schema: &ArrowSchemaRef,
    table_arrow_schema: &ArrowSchemaRef,
    iceberg_schema: &IcebergSchema,
) -> bool {
    let iceberg_fields = iceberg_schema.as_struct().fields();
    if file_arrow_schema.fields().len() != table_arrow_schema.fields().len()
        || file_arrow_schema.fields().len() != iceberg_fields.len()
    {
        return false;
    }
    for ((file_field, table_field), iceberg_field) in file_arrow_schema
        .fields()
        .iter()
        .zip(table_arrow_schema.fields().iter())
        .zip(iceberg_fields.iter())
    {
        if file_field.data_type().is_nested() {
            return false;
        }
        if file_field.name() != table_field.name() {
            return false;
        }
        if file_field.data_type() != table_field.data_type() {
            return false;
        }
        if file_field.is_nullable() != table_field.is_nullable() {
            return false;
        }
        let expected_id = iceberg_field.id.to_string();
        if file_field.metadata().get(PARQUET_FIELD_ID_META_KEY) != Some(&expected_id) {
            return false;
        }
    }
    true
}

/// Multi-partition parallel Iceberg Parquet scan planned strictly from `TableScan::plan_files()`.
///
/// Key properties:
/// - Distributes Parquet row groups across up to `SessionConfig::target_partitions()` partitions.
/// - Passes `SessionConfig::batch_size()` to `ParquetRecordBatchStreamBuilder`.
/// - Reuses `table.file_io()` (Lakekeeper vended credentials + `RustFsStorage` + OpenDAL range coalescing).
/// - Never enables Parquet `RowFilter` (avoids two-phase per-row-group S3 GET doubling; DataFusion's
///   `FilterExec` remains above the scan because `supports_filters_pushdown` returns `Inexact`).
/// - Never enables `with_row_selection_enabled(true)` (avoids the iceberg-rust 0.11.0 0-row bug).
#[derive(Debug)]
pub(crate) struct ParallelIcebergScanExec {
    table_name: String,
    file_io: FileIO,
    output_schema: ArrowSchemaRef,
    projection_names: Vec<String>,
    sorted_unique_roots: Vec<usize>,
    reorder_map: Vec<usize>,
    partitions: Vec<Vec<PartitionFileSlice>>,
    total_files: usize,
    total_row_groups: usize,
    limit: Option<usize>,
    /// Whole-scan statistics (rows from manifest `record_count`, bytes from `file_size_in_bytes`).
    statistics: Arc<Statistics>,
    /// Per-partition statistics summed over the row groups each partition reads.
    partition_stats: Vec<Arc<Statistics>>,
    plan_properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ParallelIcebergScanExec {
    #[allow(clippy::too_many_arguments)]
    fn new(
        table_name: String,
        file_io: FileIO,
        output_schema: ArrowSchemaRef,
        projection_names: Vec<String>,
        sorted_unique_roots: Vec<usize>,
        reorder_map: Vec<usize>,
        partitions: Vec<Vec<PartitionFileSlice>>,
        files: &[DataFileStats],
        total_row_groups: usize,
        limit: Option<usize>,
    ) -> Self {
        let num_partitions = partitions.len().max(1);
        let mut table_stats = table_statistics(files, &output_schema, limit, num_partitions);
        // Every planned row group is assigned to exactly one partition.
        let all_slices: Vec<PartitionFileSlice> = partitions.iter().flatten().cloned().collect();
        table_stats.column_statistics = column_statistics_of(&all_slices, &output_schema);
        let statistics = Arc::new(table_stats);
        let partition_stats = partitions
            .iter()
            .map(|slices| Arc::new(partition_statistics_of(slices, &output_schema, limit)))
            .collect();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(output_schema.clone()),
            Partitioning::UnknownPartitioning(num_partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            table_name,
            file_io,
            output_schema,
            projection_names,
            sorted_unique_roots,
            reorder_map,
            partitions,
            total_files: files.len(),
            total_row_groups,
            limit,
            statistics,
            partition_stats,
            plan_properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for ParallelIcebergScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ParallelIcebergScanExec: table={}, files={}, row_groups={}, partitions={}, projection=[{}]",
            self.table_name,
            self.total_files,
            self.total_row_groups,
            self.partitions.len(),
            self.projection_names.join(",")
        )?;
        if let Some(limit) = self.limit {
            write!(f, ", limit={limit}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ParallelIcebergScanExec {
    fn name(&self) -> &str {
        "ParallelIcebergScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ParallelIcebergScanExec takes no children".into(),
            ));
        }
        Ok(self)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    /// Statistics drive `JoinSelection` (build side and `CollectLeft`). Never errors: a partition
    /// without its own statistics gets an even, inexact share of the whole scan.
    fn partition_statistics(&self, partition: Option<usize>) -> DFResult<Arc<Statistics>> {
        Ok(match partition {
            None => self.statistics.clone(),
            Some(i) => {
                self.partition_stats.get(i).cloned().unwrap_or_else(|| {
                    Arc::new(even_share(&self.statistics, self.partitions.len()))
                })
            }
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let slices = self
            .partitions
            .get(partition)
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "ParallelIcebergScanExec invalid partition {partition} (total {})",
                    self.partitions.len()
                ))
            })?
            .clone();

        let batch_size = context.session_config().batch_size().max(1);
        let baseline = BaselineMetrics::new(&self.metrics, partition);

        let stream: Pin<Box<dyn Stream<Item = DFResult<RecordBatch>> + Send>> =
            if self.sorted_unique_roots.is_empty() {
                build_empty_projection_stream(
                    slices,
                    self.output_schema.clone(),
                    batch_size,
                    self.limit,
                    baseline,
                )
            } else {
                build_parquet_partition_stream(
                    self.file_io.clone(),
                    slices,
                    self.output_schema.clone(),
                    self.sorted_unique_roots.clone(),
                    self.reorder_map.clone(),
                    batch_size,
                    self.limit,
                    baseline,
                )
            };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.output_schema.clone(),
            stream,
        )))
    }
}

fn build_empty_projection_stream(
    slices: Vec<PartitionFileSlice>,
    output_schema: ArrowSchemaRef,
    batch_size: usize,
    limit: Option<usize>,
    baseline: BaselineMetrics,
) -> Pin<Box<dyn Stream<Item = DFResult<RecordBatch>> + Send>> {
    let mut total_rows: usize = 0;
    for slice in &slices {
        let parquet_meta: &ParquetMetaData = slice.metadata.metadata();
        for &rg_idx in &slice.row_groups {
            let rg_rows = usize::try_from(parquet_meta.row_group(rg_idx).num_rows()).unwrap_or(0);
            total_rows = total_rows.saturating_add(rg_rows);
        }
    }
    if let Some(limit) = limit {
        total_rows = total_rows.min(limit);
    }

    let mut batches = Vec::new();
    let mut remaining = total_rows;
    while remaining > 0 {
        let n = remaining.min(batch_size);
        remaining -= n;
        let timer = baseline.elapsed_compute().timer();
        let batch = RecordBatch::try_new_with_options(
            output_schema.clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(DataFusionError::from);
        timer.done();
        if let Ok(ref b) = batch {
            baseline.record_output(b.num_rows());
        }
        batches.push(batch);
    }
    Box::pin(futures::stream::iter(batches))
}

#[allow(clippy::too_many_arguments)]
fn build_parquet_partition_stream(
    file_io: FileIO,
    slices: Vec<PartitionFileSlice>,
    output_schema: ArrowSchemaRef,
    sorted_unique_roots: Vec<usize>,
    reorder_map: Vec<usize>,
    batch_size: usize,
    limit: Option<usize>,
    baseline: BaselineMetrics,
) -> Pin<Box<dyn Stream<Item = DFResult<RecordBatch>> + Send>> {
    let per_file = futures::stream::iter(slices).then(move |slice| {
        let file_io = file_io.clone();
        let output_schema = output_schema.clone();
        let sorted_unique_roots = sorted_unique_roots.clone();
        let reorder_map = reorder_map.clone();
        let baseline = baseline.clone();
        async move {
            let input = file_io.new_input(&slice.file_path).map_err(to_df_err)?;
            let file_read = input.reader().await.map_err(to_df_err)?;
            let reader = ArrowFileReader::new(
                FileMetadata {
                    size: slice.file_size,
                },
                file_read,
            );
            let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
                reader,
                (*slice.metadata).clone(),
            );
            let mask = ProjectionMask::roots(
                builder.parquet_schema(),
                sorted_unique_roots.iter().copied(),
            );
            let stream = builder
                .with_projection(mask)
                .with_row_groups(slice.row_groups)
                .with_batch_size(batch_size)
                .build()
                .map_err(|err| DataFusionError::External(Box::new(err)))?;

            let mapped = stream.map(move |item| {
                let timer = baseline.elapsed_compute().timer();
                let res = item
                    .map_err(|err| DataFusionError::External(Box::new(err)))
                    .and_then(|batch| adapt_batch(&batch, &output_schema, &reorder_map));
                timer.done();
                if let Ok(ref b) = res {
                    baseline.record_output(b.num_rows());
                }
                res
            });
            Ok::<_, DataFusionError>(mapped)
        }
    });

    let flattened = per_file.try_flatten();
    if let Some(limit) = limit {
        let mut remaining = limit;
        let limited = flattened.try_filter_map(move |batch| {
            let out = if remaining == 0 {
                Ok(None)
            } else if batch.num_rows() <= remaining {
                remaining -= batch.num_rows();
                Ok(Some(batch))
            } else {
                let sliced = batch.slice(0, remaining);
                remaining = 0;
                Ok(Some(sliced))
            };
            futures::future::ready(out)
        });
        Box::pin(limited)
    } else {
        Box::pin(flattened)
    }
}

fn adapt_batch(
    batch: &RecordBatch,
    output_schema: &ArrowSchemaRef,
    reorder_map: &[usize],
) -> DFResult<RecordBatch> {
    let columns: Vec<ArrayRef> =
        reorder_map
            .iter()
            .map(|&idx| {
                batch.columns().get(idx).cloned().ok_or_else(|| {
                    DataFusionError::Internal("projected column out of bounds".into())
                })
            })
            .collect::<DFResult<_>>()?;
    RecordBatch::try_new(output_schema.clone(), columns).map_err(DataFusionError::from)
}

fn to_df_err(err: iceberg::Error) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, fs::File, path::Path, sync::Arc};

    use datafusion::common::ScalarValue;
    use datafusion::{
        arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema as ArrowSchema},
        },
        parquet::{
            arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY},
            file::properties::WriterProperties,
        },
        physical_plan::{ExecutionPlan, collect, displayable},
        prelude::{SessionConfig, SessionContext},
    };
    use iceberg::{
        Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent,
        io::{FileIOBuilder, LocalFsStorageFactory},
        memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder},
        spec::{
            DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, ManifestListWriter,
            ManifestWriterBuilder, NestedField, PrimitiveType, Schema as IcebergSchema, Snapshot,
            Struct, Summary, TableMetadataBuilder, Type,
        },
        transaction::{ApplyTransactionAction, Transaction},
        writer::{
            IcebergWriter, IcebergWriterBuilder,
            base_writer::data_file_writer::DataFileWriterBuilder,
            file_writer::{
                ParquetWriterBuilder,
                location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
                rolling_writer::RollingFileWriterBuilder,
            },
        },
    };
    use tempfile::TempDir;

    use super::*;

    async fn build_memory_catalog(dir: &Path) -> Arc<MemoryCatalog> {
        let warehouse = dir.to_string_lossy().into_owned();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "lake",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), warehouse)]),
            )
            .await
            .unwrap();
        let ns = NamespaceIdent::new("demo".to_owned());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        Arc::new(catalog)
    }

    async fn create_session(
        catalog: Arc<dyn Catalog>,
        target_partitions: usize,
        batch_size: usize,
    ) -> SessionContext {
        let provider = ParallelIcebergCatalogProvider::try_new(catalog)
            .await
            .unwrap();
        let config = SessionConfig::new()
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema("lake", "demo")
            .with_target_partitions(target_partitions)
            .with_batch_size(batch_size);
        let ctx = SessionContext::new_with_config(config);
        ctx.register_catalog("lake", Arc::new(provider));
        ctx
    }

    fn plan_contains(plan: &Arc<dyn ExecutionPlan>, needle: &str) -> bool {
        displayable(plan.as_ref())
            .indent(true)
            .to_string()
            .contains(needle)
    }

    fn find_scan_partitions(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
        if plan.name() == "ParallelIcebergScanExec" {
            return Some(plan.properties().output_partitioning().partition_count());
        }
        for child in plan.children() {
            if let Some(p) = find_scan_partitions(child) {
                return Some(p);
            }
        }
        None
    }

    async fn write_rows_to_table(
        catalog: &Arc<MemoryCatalog>,
        table: &Table,
        ids: Vec<i64>,
        labels: Vec<&str>,
        max_rg_rows: usize,
    ) -> Table {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                "1".to_owned(),
            )])),
            Field::new("label", DataType::Utf8, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                "2".to_owned(),
            )])),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(labels)),
            ],
        )
        .unwrap();

        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(max_rg_rows))
            .build();
        let parquet = ParquetWriterBuilder::new(props, table.metadata().current_schema().clone());
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            parquet,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new("test".into(), None, DataFileFormat::Parquet),
        );
        let mut writer = DataFileWriterBuilder::new(rolling)
            .build(None)
            .await
            .unwrap();
        writer.write(batch).await.unwrap();
        let files = writer.close().await.unwrap();
        let tx = Transaction::new(table);
        tx.fast_append()
            .add_data_files(files)
            .apply(tx)
            .unwrap()
            .commit(catalog.as_ref())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn parallel_scan_splits_row_groups_for_target_partitions_2_and_4() {
        let temp = TempDir::new().unwrap();
        let catalog = build_memory_catalog(temp.path()).await;

        let schema = IcebergSchema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::required(
                    2,
                    "label",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .unwrap();
        let table = catalog
            .create_table(
                &NamespaceIdent::new("demo".to_owned()),
                TableCreation::builder()
                    .name("items".to_owned())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();

        let ids: Vec<i64> = (1..=20).collect();
        let labels_owned: Vec<String> = ids.iter().map(|i| format!("row-{i}")).collect();
        let labels: Vec<&str> = labels_owned.iter().map(String::as_str).collect();
        // 20 rows with max 5 rows/RG => 4 row groups.
        write_rows_to_table(&catalog, &table, ids, labels, 5).await;

        for target_partitions in [2usize, 4usize] {
            let ctx = create_session(catalog.clone(), target_partitions, 4).await;

            // 1. Filtered query with reordered projection: FilterExec must be retained.
            let plan = ctx
                .sql("SELECT label, id FROM items WHERE id > 10 AND id <= 15 ORDER BY id")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            assert!(
                plan_contains(&plan, "ParallelIcebergScanExec"),
                "expected ParallelIcebergScanExec for target_partitions={target_partitions}:\n{}",
                displayable(plan.as_ref()).indent(true)
            );
            assert!(
                plan_contains(&plan, "FilterExec"),
                "expected FilterExec to be retained"
            );
            assert_eq!(find_scan_partitions(&plan), Some(target_partitions));

            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            let got: Vec<(String, i64)> = batches
                .iter()
                .flat_map(|b| {
                    let l = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                    let id = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                    (0..b.num_rows()).map(move |r| (l.value(r).to_owned(), id.value(r)))
                })
                .collect();
            assert_eq!(
                got,
                vec![
                    ("row-11".into(), 11),
                    ("row-12".into(), 12),
                    ("row-13".into(), 13),
                    ("row-14".into(), 14),
                    ("row-15".into(), 15),
                ]
            );

            // 2a. SELECT COUNT(*) is answered from the scan's exact row statistics (no scan).
            let count_plan = ctx
                .sql("SELECT COUNT(*) AS cnt FROM items")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            assert!(!plan_contains(&count_plan, "ParallelIcebergScanExec"));
            // 2b. Empty projection through the scan: one constant per row.
            let one_plan = ctx
                .sql("SELECT 1 AS one FROM items")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            assert!(
                plan_contains(&one_plan, "projection=[]"),
                "expected an empty-projection scan:\n{}",
                displayable(one_plan.as_ref()).indent(true)
            );
            let one_batches = collect(one_plan, ctx.task_ctx()).await.unwrap();
            let one_rows: usize = one_batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(one_rows, 20);
            let count_batches = collect(count_plan, ctx.task_ctx()).await.unwrap();
            let cnt = count_batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(cnt, 20);

            // 3. Limit pushdown
            let limit_batches = ctx
                .sql("SELECT id FROM items LIMIT 3")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let limit_rows: usize = limit_batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(limit_rows, 3);
        }
    }

    async fn create_id_label_table(catalog: &Arc<MemoryCatalog>, name: &str) -> Table {
        let schema = IcebergSchema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::required(
                    2,
                    "label",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .unwrap();
        catalog
            .create_table(
                &NamespaceIdent::new("demo".to_owned()),
                TableCreation::builder()
                    .name(name.to_owned())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap()
    }

    async fn fill_table(
        catalog: &Arc<MemoryCatalog>,
        table: &Table,
        rows: i64,
        max_rg_rows: usize,
    ) {
        let ids: Vec<i64> = (1..=rows).collect();
        let labels_owned: Vec<String> = ids.iter().map(|i| format!("row-{i}")).collect();
        let labels: Vec<&str> = labels_owned.iter().map(String::as_str).collect();
        write_rows_to_table(catalog, table, ids, labels, max_rg_rows).await;
    }

    fn find_node(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Option<Arc<dyn ExecutionPlan>> {
        if plan.name() == name {
            return Some(plan.clone());
        }
        plan.children()
            .into_iter()
            .find_map(|child| find_node(child, name))
    }

    #[tokio::test]
    async fn scan_reports_row_count_and_per_partition_statistics() {
        let temp = TempDir::new().unwrap();
        let catalog = build_memory_catalog(temp.path()).await;
        let table = create_id_label_table(&catalog, "items").await;
        // 20 rows with max 5 rows/RG => 4 row groups => 2 row groups per partition.
        fill_table(&catalog, &table, 20, 5).await;

        let ctx = create_session(catalog.clone(), 2, 8_192).await;
        let plan = ctx
            .sql("SELECT id, label FROM items")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let scan = find_node(&plan, "ParallelIcebergScanExec").expect("parallel scan");

        let whole = scan.partition_statistics(None).unwrap();
        assert_eq!(whole.num_rows, Precision::Exact(20));
        let bytes = *whole.total_byte_size.get_value().expect("byte size");
        assert!(bytes > 0);
        assert!(!whole.total_byte_size.is_exact().unwrap_or(true));
        assert_eq!(whole.column_statistics.len(), 2);

        let p0 = scan.partition_statistics(Some(0)).unwrap();
        let p1 = scan.partition_statistics(Some(1)).unwrap();
        assert_eq!(p0.num_rows, Precision::Exact(10));
        assert_eq!(p1.num_rows, Precision::Exact(10));
        assert!(p0.total_byte_size.get_value().is_some_and(|b| *b > 0));
        assert!(!p0.total_byte_size.is_exact().unwrap_or(true));

        // Column bounds and null counts from the Parquet footers (inexact).
        let id = &whole.column_statistics[0];
        assert_eq!(
            id.min_value,
            Precision::Inexact(ScalarValue::Int64(Some(1)))
        );
        assert_eq!(
            id.max_value,
            Precision::Inexact(ScalarValue::Int64(Some(20)))
        );
        assert_eq!(id.null_count, Precision::Inexact(0));
        assert_eq!(
            p1.column_statistics[0].min_value,
            Precision::Inexact(ScalarValue::Int64(Some(11)))
        );
        let label = &whole.column_statistics[1];
        assert!(label.min_value.get_value().is_some());

        // A partition the scan does not have: an inexact even share, not an error.
        let missing = scan.partition_statistics(Some(7)).unwrap();
        assert_eq!(missing.num_rows, Precision::Inexact(10));

        // `SELECT COUNT(*)` stays correct with exact row statistics.
        let batches = ctx
            .sql("SELECT COUNT(*) FROM items")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let cnt = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(cnt, 20);
    }

    #[test]
    fn table_statistics_sum_record_counts_and_mark_deletes_inexact() {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        let clean = [
            DataFileStats {
                record_count: Some(100),
                footer_rows: 100,
                file_size_in_bytes: 1_000,
                has_deletes: false,
            },
            DataFileStats {
                record_count: None,
                footer_rows: 50,
                file_size_in_bytes: 500,
                has_deletes: false,
            },
        ];
        let stats = table_statistics(&clean, &schema, None, 2);
        assert_eq!(stats.num_rows, Precision::Exact(150));
        assert_eq!(stats.total_byte_size, Precision::Inexact(1_500));

        let mut with_deletes = clean;
        with_deletes[1].has_deletes = true;
        let stats = table_statistics(&with_deletes, &schema, None, 2);
        assert_eq!(stats.num_rows, Precision::Inexact(150));
        assert_eq!(stats.total_byte_size, Precision::Inexact(1_500));

        // A pushed-down limit applies per partition: at most limit x partitions rows.
        let stats = table_statistics(&clean, &schema, Some(10), 2);
        assert_eq!(stats.num_rows, Precision::Inexact(20));
        assert_eq!(stats.total_byte_size, Precision::Inexact(200));
    }

    #[tokio::test]
    async fn statistics_put_the_smaller_table_on_the_hash_join_build_side() {
        let temp = TempDir::new().unwrap();
        let catalog = build_memory_catalog(temp.path()).await;
        let big = create_id_label_table(&catalog, "big_facts").await;
        fill_table(&catalog, &big, 2_000, 250).await;
        let small = create_id_label_table(&catalog, "small_dim").await;
        fill_table(&catalog, &small, 5, 5).await;

        let ctx = create_session(catalog.clone(), 2, 8_192).await;
        // The large table is written first, i.e. on the left (build) side of the SQL text.
        let plan = ctx
            .sql(
                "SELECT b.id, s.label FROM big_facts b JOIN small_dim s ON b.id = s.id \
                 ORDER BY b.id",
            )
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let join = find_node(&plan, "HashJoinExec").expect("hash join");
        let build = displayable(join.children()[0].as_ref())
            .indent(true)
            .to_string();
        assert!(
            build.contains("small_dim") && !build.contains("big_facts"),
            "expected small_dim on the build side:\n{text}"
        );
        assert!(
            text.contains("mode=CollectLeft"),
            "expected the small build side to be collected once:\n{text}"
        );

        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 5);
    }

    #[tokio::test]
    async fn column_bounds_keep_a_large_join_output_off_the_build_side() {
        // P12 pattern: (small dim ⋈ fact) ⋈ mid-sized dim. Without key bounds DataFusion takes the
        // fact key as all-distinct, estimates the first join's output at |dim| rows and collects
        // it as the build side of the second join although it has |fact| rows.
        let temp = TempDir::new().unwrap();
        let catalog = build_memory_catalog(temp.path()).await;
        let dim = create_id_label_table(&catalog, "dim_small").await;
        fill_table(&catalog, &dim, 5, 5).await;
        let fact = create_id_label_table(&catalog, "fact_rows").await;
        let ids: Vec<i64> = (0..20_000).map(|i| i % 5 + 1).collect();
        let labels_owned: Vec<String> = (0..20_000).map(|i| format!("k{}", i % 50)).collect();
        let labels: Vec<&str> = labels_owned.iter().map(String::as_str).collect();
        write_rows_to_table(&catalog, &fact, ids, labels, 2_500).await;
        let mid = create_id_label_table(&catalog, "dim_mid").await;
        let mid_ids: Vec<i64> = (1..=50).collect();
        let mid_labels_owned: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
        let mid_labels: Vec<&str> = mid_labels_owned.iter().map(String::as_str).collect();
        write_rows_to_table(&catalog, &mid, mid_ids, mid_labels, 50).await;

        let ctx = create_session(catalog.clone(), 2, 8_192).await;
        let plan = ctx
            .sql(
                "SELECT COUNT(*) FROM dim_small d \
                 JOIN fact_rows f ON f.id = d.id \
                 JOIN dim_mid m ON m.label = f.label",
            )
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let upper = find_node(&plan, "HashJoinExec").expect("hash join");
        let build = displayable(upper.children()[0].as_ref())
            .indent(true)
            .to_string();
        assert!(
            build.contains("dim_mid") && !build.contains("fact_rows"),
            "expected dim_mid, not the fact join output, on the upper build side:\n{text}"
        );
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let cnt = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(cnt, 20_000);
    }

    #[tokio::test]
    async fn falls_back_to_iceberg_table_scan_when_schema_diverges_requiring_field_id_mapping() {
        let temp = TempDir::new().unwrap();
        let catalog = build_memory_catalog(temp.path()).await;

        let schema = IcebergSchema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::required(
                    2,
                    "new_label",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .unwrap();
        let table = catalog
            .create_table(
                &NamespaceIdent::new("demo".to_owned()),
                TableCreation::builder()
                    .name("evolved".to_owned())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();

        // Write a Parquet data file whose physical column is named `old_label` (pre-rename)
        // while carrying the same Iceberg field_id = 2, requiring Iceberg field-id mapping.
        let data_dir = Path::new(table.metadata().location()).join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let data_path = data_dir.join("renamed-0.parquet");
        let data_path_str = data_path.to_string_lossy().into_owned();
        let legacy_arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                "1".to_owned(),
            )])),
            Field::new("old_label", DataType::Utf8, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                "2".to_owned(),
            )])),
        ]));
        {
            let batch = RecordBatch::try_new(
                legacy_arrow_schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2])),
                    Arc::new(StringArray::from(vec!["alpha", "beta"])),
                ],
            )
            .unwrap();
            let mut writer =
                ArrowWriter::try_new(File::create(&data_path).unwrap(), legacy_arrow_schema, None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let file_size = std::fs::metadata(&data_path).unwrap().len();
        let data_file = DataFileBuilder::default()
            .partition_spec_id(0)
            .content(DataContentType::Data)
            .file_path(data_path_str)
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(file_size)
            .record_count(2)
            .partition(Struct::empty())
            .build()
            .unwrap();
        let tx = Transaction::new(&table);
        tx.fast_append()
            .add_data_files(vec![data_file])
            .apply(tx)
            .unwrap()
            .commit(catalog.as_ref())
            .await
            .unwrap();

        let ctx = create_session(catalog.clone(), 4, 8_192).await;
        let plan = ctx
            .sql("SELECT id, new_label FROM evolved ORDER BY id")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        assert!(
            plan_contains(&plan, "IcebergTableScan"),
            "expected fallback to IcebergTableScan when field-id mapping is required:\n{}",
            displayable(plan.as_ref()).indent(true)
        );
        assert!(
            !plan_contains(&plan, "ParallelIcebergScanExec"),
            "ParallelIcebergScanExec must not be used when file schema diverges"
        );

        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let got: Vec<(i64, String)> = batches
            .iter()
            .flat_map(|b| {
                let id = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let l = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
                (0..b.num_rows()).map(move |r| (id.value(r), l.value(r).to_owned()))
            })
            .collect();
        assert_eq!(got, vec![(1, "alpha".into()), (2, "beta".into())]);
    }

    #[tokio::test]
    async fn falls_back_to_iceberg_table_scan_when_delete_files_present() {
        let temp = TempDir::new().unwrap();
        let catalog = build_memory_catalog(temp.path()).await;
        let table_dir = temp.path().join("demo").join("with_deletes");
        std::fs::create_dir_all(table_dir.join("data")).unwrap();
        std::fs::create_dir_all(table_dir.join("metadata")).unwrap();

        let file_io = FileIOBuilder::new(Arc::new(LocalFsStorageFactory)).build();

        // 1. Write a Parquet data file with 3 rows (positions 0, 1, 2).
        let data_path = table_dir.join("data").join("data-0.parquet");
        let data_path_str = data_path.to_string_lossy().into_owned();
        let data_arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                "1".to_owned(),
            )])),
            Field::new("label", DataType::Utf8, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                "2".to_owned(),
            )])),
        ]));
        {
            let batch = RecordBatch::try_new(
                data_arrow_schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                    Arc::new(StringArray::from(vec!["a", "b", "c"])),
                ],
            )
            .unwrap();
            let mut writer =
                ArrowWriter::try_new(File::create(&data_path).unwrap(), data_arrow_schema, None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let data_file_size = std::fs::metadata(&data_path).unwrap().len();

        // 2. Write a Parquet positional delete file deleting position 1 (row id = 2).
        let del_path = table_dir.join("data").join("pos-del-0.parquet");
        let del_path_str = del_path.to_string_lossy().into_owned();
        let del_arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("file_path", DataType::Utf8, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                "2147483546".to_owned(),
            )])),
            Field::new("pos", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                "2147483545".to_owned(),
            )])),
        ]));
        {
            let batch = RecordBatch::try_new(
                del_arrow_schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec![data_path_str.as_str()])),
                    Arc::new(Int64Array::from(vec![1i64])),
                ],
            )
            .unwrap();
            let mut writer =
                ArrowWriter::try_new(File::create(&del_path).unwrap(), del_arrow_schema, None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let del_file_size = std::fs::metadata(&del_path).unwrap().len();

        // 3. Build Iceberg v2 manifests (1 data manifest + 1 delete manifest), manifest list,
        //    and metadata JSON, then register the table into MemoryCatalog.
        let iceberg_schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    Arc::new(NestedField::required(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                    Arc::new(NestedField::required(
                        2,
                        "label",
                        Type::Primitive(PrimitiveType::String),
                    )),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = iceberg::spec::PartitionSpec::unpartition_spec();
        let snapshot_id = 1001i64;

        let data_manifest_path = table_dir
            .join("metadata")
            .join("data-manifest.avro")
            .to_string_lossy()
            .into_owned();
        let mut data_manifest_writer = ManifestWriterBuilder::new(
            file_io.new_output(&data_manifest_path).unwrap(),
            Some(snapshot_id),
            iceberg_schema.clone(),
            partition_spec.clone(),
        )
        .build_v2_data();
        data_manifest_writer
            .add_file(
                DataFileBuilder::default()
                    .partition_spec_id(0)
                    .content(DataContentType::Data)
                    .file_path(data_path_str)
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(data_file_size)
                    .record_count(3)
                    .partition(Struct::empty())
                    .build()
                    .unwrap(),
                1,
            )
            .unwrap();
        let data_manifest_file = data_manifest_writer.write_manifest_file().await.unwrap();

        let del_manifest_path = table_dir
            .join("metadata")
            .join("delete-manifest.avro")
            .to_string_lossy()
            .into_owned();
        let mut del_manifest_writer = ManifestWriterBuilder::new(
            file_io.new_output(&del_manifest_path).unwrap(),
            Some(snapshot_id),
            iceberg_schema.clone(),
            partition_spec.clone(),
        )
        .build_v2_deletes();
        del_manifest_writer
            .add_file(
                DataFileBuilder::default()
                    .partition_spec_id(0)
                    .content(DataContentType::PositionDeletes)
                    .file_path(del_path_str)
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(del_file_size)
                    .record_count(1)
                    .partition(Struct::empty())
                    .build()
                    .unwrap(),
                1,
            )
            .unwrap();
        let del_manifest_file = del_manifest_writer.write_manifest_file().await.unwrap();

        let manifest_list_path = table_dir
            .join("metadata")
            .join("snap-1001.avro")
            .to_string_lossy()
            .into_owned();
        let mut manifest_list_writer = ManifestListWriter::v2(
            file_io
                .new_output(&manifest_list_path)
                .unwrap()
                .writer()
                .await
                .unwrap(),
            snapshot_id,
            None,
            1,
        );
        manifest_list_writer
            .add_manifests(vec![data_manifest_file, del_manifest_file].into_iter())
            .unwrap();
        manifest_list_writer.close().await.unwrap();

        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_sequence_number(1)
            .with_timestamp_ms(1_700_000_000_000)
            .with_manifest_list(manifest_list_path)
            .with_summary(Summary {
                operation: iceberg::spec::Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .build();

        let metadata = TableMetadataBuilder::new(
            iceberg_schema.as_ref().clone(),
            iceberg::spec::UnboundPartitionSpec::builder()
                .with_spec_id(0)
                .build(),
            iceberg::spec::SortOrder::unsorted_order(),
            table_dir.to_string_lossy().into_owned(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .add_snapshot(snapshot)
        .unwrap()
        .set_ref(
            "main",
            iceberg::spec::SnapshotReference::new(
                snapshot_id,
                iceberg::spec::SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            ),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let metadata_path = table_dir
            .join("metadata")
            .join("v1.metadata.json")
            .to_string_lossy()
            .into_owned();
        let metadata_json = serde_json::to_vec(&metadata).unwrap();
        std::fs::write(&metadata_path, metadata_json).unwrap();

        let ident = TableIdent::from_strs(["demo", "with_deletes"]).unwrap();
        catalog.register_table(&ident, metadata_path).await.unwrap();

        let ctx = create_session(catalog.clone(), 4, 8_192).await;
        let plan = ctx
            .sql("SELECT id, label FROM with_deletes ORDER BY id")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        assert!(
            plan_contains(&plan, "IcebergTableScan"),
            "expected fallback to IcebergTableScan when positional delete files exist:\n{}",
            displayable(plan.as_ref()).indent(true)
        );
        assert!(
            !plan_contains(&plan, "ParallelIcebergScanExec"),
            "ParallelIcebergScanExec must not be used when delete files exist"
        );

        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let got: Vec<(i64, String)> = batches
            .iter()
            .flat_map(|b| {
                let id = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let l = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
                (0..b.num_rows()).map(move |r| (id.value(r), l.value(r).to_owned()))
            })
            .collect();
        assert_eq!(got, vec![(1, "a".into()), (3, "c".into())]);
    }
}
