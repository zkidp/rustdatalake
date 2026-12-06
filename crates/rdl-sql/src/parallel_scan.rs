use std::{
    collections::HashMap,
    fmt,
    pin::Pin,
    sync::{Arc, RwLock},
};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::{ArrayRef, RecordBatch, RecordBatchOptions},
        datatypes::SchemaRef as ArrowSchemaRef,
    },
    catalog::{CatalogProvider, SchemaProvider, Session},
    common::DataFusionError,
    datasource::{TableProvider, TableType},
    error::Result as DFResult,
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableProviderFilterPushDown, dml::InsertOp},
    parquet::{
        arrow::{
            PARQUET_FIELD_ID_META_KEY, ParquetRecordBatchStreamBuilder, ProjectionMask,
            arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions},
        },
        file::metadata::ParquetMetaData,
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
            planned_files.len(),
            all_row_groups.len(),
            limit,
        );

        Ok(Some(Arc::new(exec)))
    }
}

struct PlannedFile {
    file_path: String,
    file_size: u64,
    metadata: Arc<ArrowReaderMetadata>,
}

#[derive(Clone)]
struct PartitionFileSlice {
    file_path: String,
    file_size: u64,
    metadata: Arc<ArrowReaderMetadata>,
    row_groups: Vec<usize>,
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
        total_files: usize,
        total_row_groups: usize,
        limit: Option<usize>,
    ) -> Self {
        let num_partitions = partitions.len().max(1);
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
            total_files,
            total_row_groups,
            limit,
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

            // 2. Empty projection: SELECT COUNT(*)
            let count_plan = ctx
                .sql("SELECT COUNT(*) AS cnt FROM items")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            assert!(plan_contains(&count_plan, "ParallelIcebergScanExec"));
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
