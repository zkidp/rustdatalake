# T18 上游 Issue 草稿与最小复现（`apache/iceberg-rust`）

本文件包含 T18 性能调查中定位到的 3 个 `apache/iceberg-rust`（`0.11.0`）上游问题草稿与最小复现代码，供开发者审查后自行提交至 `https://github.com/apache/iceberg-rust/issues`（代理不代提交）。

所有问题均基于 `iceberg = "0.11.0"`、`iceberg-datafusion = "0.11.0"`、`datafusion = "54.2.0"`、`parquet = "58.4.2"` 在 TPC-H SF1 数据集上实测复现。

---

## Issue 1: `iceberg-datafusion`: `IcebergTableScan` hardcodes single-partition output and ignores `TaskContext` `batch_size`

**Target repo:** `apache/iceberg-rust`  
**Labels:** `enhancement`, `datafusion`, `performance`  
**Title:** `[iceberg-datafusion] IcebergTableScan hardcodes UnknownPartitioning(1) and ignores SessionConfig::batch_size()`

### Summary

In `iceberg-datafusion 0.11.0`, `IcebergTableScan::compute_properties()` hardcodes `Partitioning::UnknownPartitioning(1)` and `IcebergTableScan::execute()` ignores both `_partition` and `_context`:

- `crates/integrations/datafusion/src/physical_plan/scan.rs`:
  - `compute_properties()` sets `Partitioning::UnknownPartitioning(1)` (with a `// TODO:` comment).
  - `execute(&self, _partition: usize, _context: Arc<TaskContext>)` does not split planned `FileScanTask`s across `target_partitions` and does not forward `_context.session_config().batch_size()` to `TableScanBuilder::with_batch_size(...)` (so `parquet-rs` falls back to its default `1024` instead of DataFusion's `8192`).

As a result, DataFusion is forced to insert `RepartitionExec: partitioning=RoundRobinBatch(N), input_partitions=1` above every `IcebergTableScan`, funneling all Parquet decoding and S3 fetching through a single DataFusion output partition. On TPC-H SF1 over local S3-compatible storage (4 cores), `IcebergTableScan` leaves multi-core scan parallelism unused even when files have dozens of row groups or multiple data files; comparing 4-partition DataFusion `ListingTable` (`B'`) against 1-partition (`B'_1p`) on the exact same files shows a **1.60x–2.21x** slowdown across Q01/Q03/Q06/Q09/Q18/Q21 solely from losing scan parallelism.

### Minimal Reproduction

```rust
use std::{collections::HashMap, sync::Arc};
use datafusion::{
    arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema as ArrowSchema},
    },
    parquet::{arrow::PARQUET_FIELD_ID_META_KEY, file::properties::WriterProperties},
    physical_plan::displayable,
    prelude::{SessionConfig, SessionContext},
};
use iceberg::{
    Catalog, CatalogBuilder, NamespaceIdent, TableCreation,
    io::LocalFsStorageFactory,
    memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder},
    spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type},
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
use iceberg_datafusion::IcebergCatalogProvider;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let catalog = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "mem",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    dir.path().to_string_lossy().into_owned(),
                )]),
            )
            .await?,
    );
    let ns = NamespaceIdent::new("demo".into());
    catalog.create_namespace(&ns, HashMap::new()).await?;

    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()?;
    let table = catalog
        .create_table(
            &ns,
            TableCreation::builder().name("t".into()).schema(schema).build(),
        )
        .await?;

    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )])),
    ]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(Int64Array::from((0..40_000i64).collect::<Vec<_>>()))],
    )?;

    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10_000))
        .build();
    let parquet = ParquetWriterBuilder::new(props, table.metadata().current_schema().clone());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new("part".into(), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
    writer.write(batch).await?;
    let files = writer.close().await?;
    let tx = Transaction::new(&table);
    tx.fast_append()
        .add_data_files(files)
        .apply(tx)?
        .commit(catalog.as_ref())
        .await?;

    let provider = IcebergCatalogProvider::try_new(catalog).await?;
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(4)
            .with_batch_size(8_192),
    );
    ctx.register_catalog("mem", Arc::new(provider));

    let plan = ctx
        .sql("SELECT COUNT(*) FROM mem.demo.t WHERE id >= 0")
        .await?
        .create_physical_plan()
        .await?;
    println!("{}", displayable(plan.as_ref()).indent(true));
    Ok(())
}
```

### Observed Output

```text
...
  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
    IcebergTableScan projection:[id] predicate:[id >= 0]
```

And every emitted batch from `IcebergTableScan` has `<= 1024` rows instead of the configured `8192`.

### Proposed Direction

1. Plan `FileScanTask`s during `TableProvider::scan()` (or lazily split byte ranges / tasks across `state.config().target_partitions()`), exposing `Partitioning::UnknownPartitioning(num_partitions)`.
2. Forward `context.session_config().batch_size()` to `TableScanBuilder::with_batch_size(Some(batch_size))`.

---

## Issue 2: `iceberg`: `ArrowReader` unconditionally enables Parquet `RowFilter` (doubling S3 range GETs per row group) and has no Parquet footer cache

**Target repo:** `apache/iceberg-rust`  
**Labels:** `enhancement`, `performance`, `arrow`  
**Title:** `[iceberg] Unconditional Parquet RowFilter in ArrowReader doubles S3 range GETs per row group; no footer metadata caching`

### Summary

In `iceberg 0.11.0` (`crates/iceberg/src/arrow/reader/pipeline.rs:601-615`), whenever a `FileScanTask` carries a predicate, `FileScanTaskReader::process()` unconditionally attaches a Parquet `RowFilter` (`record_batch_stream_builder.with_row_filter(row_filter)`).

In `parquet-rs`, evaluating a `RowFilter` executes **two sequential `get_byte_ranges()` calls per row group**:
1. First round-trip: fetch only the filter column(s) for the row group, decode and evaluate the predicate;
2. Second round-trip: fetch the remaining projected columns for the same row group.

When the filter column is unsorted/uniform (e.g. TPC-H `lineitem.l_shipdate` in Q01/Q06, where 0 row groups are pruned and every row group has matching rows) or has low selectivity (Q01 retains 98.6% of rows), this **doubles the number of synchronous S3 HTTP 206 GET round-trips** while still reading nearly the same bytes—and when invoked via `iceberg-datafusion` (`TableProviderFilterPushDown::Inexact`), DataFusion evaluates `FilterExec` a second time anyway.

Additionally, `ArrowReader::open_parquet_file()` re-fetches Parquet footers (`512 KiB` prefetch per file, and a second full-footer GET if footer > `512 KiB`) on every scan with no optional metadata cache.

### Empirical Evidence (TPC-H SF1 `lineitem`, 2 Parquet files on local S3-compatible store)

Direct `Table::scan().select(["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"])` micro-benchmark (`--release`, 1 cold + 3 warm median):

| Row Group Layout | Variant | Warm Median (ms) | Rows |
| --- | --- | ---: | ---: |
| 733 RGs (8,192 rows/RG) | `batch=1024, no_pred` | `2,867.4` | 6,001,215 |
| 733 RGs (8,192 rows/RG) | `batch=1024, q6_pred (RowFilter)` | **`5,743.2` (2.00× slower)** | 114,160 |
| 6 RGs (1,048,576 rows/RG) | `batch=1024, no_pred` | `670.8` | 6,001,215 |
| 6 RGs (1,048,576 rows/RG) | `batch=1024, q6_pred (RowFilter)` | **`1,088.7` (1.62× slower)** | 114,160 |

Wire-level HTTP requests to S3 for a single Q06 query:
- DataFusion `ListingTable` (`object_store`, no `RowFilter`, cached footer): **733 Parquet GETs** (733 RGs) / **6 Parquet GETs** (6 RGs).
- `iceberg-datafusion` + `ArrowReader` (mandatory `RowFilter`, no footer cache): **1,471 Parquet GETs** (733 RGs) / **14 Parquet GETs** (6 RGs).

### Minimal Reproduction

```rust
use std::time::Instant;
use futures::TryStreamExt;
use iceberg::{
    expr::Reference,
    spec::Datum,
    table::Table,
};

async fn bench_scan(table: &Table, with_pred: bool) -> iceberg::Result<(f64, usize)> {
    let cols = ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"];
    let pred = Reference::new("l_shipdate")
        .greater_than_or_equal_to(Datum::date(8766)) // 1994-01-01
        .and(Reference::new("l_shipdate").less_than(Datum::date(9131))) // 1995-01-01
        .and(
            Reference::new("l_discount")
                .greater_than_or_equal_to(Datum::decimal_from_str("0.05")?),
        )
        .and(
            Reference::new("l_discount")
                .less_than_or_equal_to(Datum::decimal_from_str("0.07")?),
        )
        .and(Reference::new("l_quantity").less_than(Datum::decimal_from_str("24.00")?));

    let t0 = Instant::now();
    let mut builder = table.scan().select(cols);
    if with_pred {
        builder = builder.with_filter(pred);
    }
    let mut stream = builder.build()?.to_arrow().await?;
    let mut rows = 0usize;
    while let Some(batch) = stream.try_next().await? {
        rows += batch.num_rows();
    }
    Ok((t0.elapsed().as_secs_f64() * 1_000.0, rows))
}
```

Running `bench_scan(&lineitem, false)` vs `bench_scan(&lineitem, true)` over S3 shows `with_pred = true` is **1.6×–2.0× slower** and emits **2×** as many S3 range GET requests.

### Proposed Direction

1. Expose a `with_row_filter_enabled(bool)` knob on `TableScanBuilder` / `ArrowReaderBuilder` (decoupled from row-group min/max statistics pruning, which is already controlled by `with_row_group_filtering_enabled(bool)`), or allow query engines like DataFusion that already run `FilterExec` to opt out of two-phase `RowFilter` fetches.
2. Add an optional pluggable Parquet footer metadata cache (`(file_path, file_size) -> Arc<ParquetMetaData>`) to `ArrowReaderBuilder` / `TableScan`.

---

## Issue 3: `iceberg` / `iceberg-datafusion`: `with_row_selection_enabled(true)` returns 0 rows on `Date32` + `Decimal128` predicates, and `expr_to_predicate` drops `Decimal128` filters

**Target repo:** `apache/iceberg-rust`  
**Labels:** `bug`, `arrow`, `datafusion`  
**Title:** `[iceberg] with_row_selection_enabled(true) returns 0 rows on combined Date + Decimal128 predicate (and iceberg-datafusion drops Decimal128 filters)`

### Summary

Two related predicate issues observed in `0.11.0` on TPC-H SF1 `lineitem` (Q06 predicate: `l_shipdate >= 1994-01-01 AND l_shipdate < 1995-01-01 AND l_discount >= 0.05 AND l_discount <= 0.07 AND l_quantity < 24.00`, where `l_discount` and `l_quantity` are `Decimal(15, 2)` and `l_shipdate` is `Date`):

1. **Correctness bug in `iceberg` (`with_row_selection_enabled(true)`):**
   - With `with_row_selection_enabled(false)` (default), `table.scan().select(cols).with_filter(q6_pred).build()?.to_arrow()` returns the exact expected **`114,160` rows**.
   - Enabling `.with_row_selection_enabled(true)` on the **exact same table, files, and predicate** silently returns **`0` rows** (tested on both 8,192-row and 1,048,576-row row-group Parquet files written by `iceberg::writer::file_writer::ParquetWriterBuilder`).
2. **Missing `Decimal128` pushdown in `iceberg-datafusion` (`expr_to_predicate.rs`):**
   - In `EXPLAIN ANALYZE` of TPC-H Q06 via `IcebergCatalogProvider`:
     ```text
     FilterExec: l_shipdate@3 >= 1994-01-01 AND l_shipdate@3 < 1995-01-01 AND l_discount@2 >= Some(5),15,2 AND l_discount@2 <= Some(7),15,2 AND l_quantity@0 < Some(2400),15,2
       RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
         IcebergTableScan projection:[l_quantity,l_extendedprice,l_discount,l_shipdate] predicate:[(l_shipdate >= 1994-01-01) AND (l_shipdate < 1995-01-01)]
     ```
     The three `Decimal128` comparisons on `l_discount` and `l_quantity` are silently dropped by `convert_filters_to_predicate`, leaving only the `l_shipdate` predicates pushed down.

### Minimal Reproduction (Part 1: `with_row_selection_enabled(true)` returning 0 rows)

```rust
use std::{collections::HashMap, sync::Arc};
use futures::TryStreamExt;
use iceberg::{
    Catalog, CatalogBuilder, NamespaceIdent, TableCreation,
    arrow::schema_to_arrow_schema,
    expr::Reference,
    io::LocalFsStorageFactory,
    memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder},
    spec::{DataFileFormat, Datum, NestedField, PrimitiveType, Schema, Type},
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
use arrow_array::{Date32Array, Decimal128Array, RecordBatch};
use parquet::file::properties::WriterProperties;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "mem",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                dir.path().to_string_lossy().into_owned(),
            )]),
        )
        .await?;
    let ns = NamespaceIdent::new("demo".into());
    catalog.create_namespace(&ns, HashMap::new()).await?;

    let schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(1, "l_shipdate", Type::Primitive(PrimitiveType::Date))),
            Arc::new(NestedField::required(2, "l_discount", Type::Primitive(PrimitiveType::Decimal { precision: 15, scale: 2 }))),
            Arc::new(NestedField::required(3, "l_quantity", Type::Primitive(PrimitiveType::Decimal { precision: 15, scale: 2 }))),
        ])
        .build()?;
    let table = catalog
        .create_table(&ns, TableCreation::builder().name("lineitem".into()).schema(schema).build())
        .await?;

    let arrow_schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    // Row 0 matches all predicates: date=1994-06-01 (8917), discount=0.06 (6), quantity=10.00 (1000).
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Date32Array::from(vec![8917, 8000])),
            Arc::new(Decimal128Array::from(vec![6i128, 10i128]).with_precision_and_scale(15, 2)?),
            Arc::new(Decimal128Array::from(vec![1000i128, 3000i128]).with_precision_and_scale(15, 2)?),
        ],
    )?;

    let parquet = ParquetWriterBuilder::new(
        WriterProperties::default(),
        table.metadata().current_schema().clone(),
    );
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new("part".into(), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
    writer.write(batch).await?;
    let files = writer.close().await?;
    let tx = Transaction::new(&table);
    let table = tx.fast_append().add_data_files(files).apply(tx)?.commit(&catalog).await?;

    let pred = Reference::new("l_shipdate")
        .greater_than_or_equal_to(Datum::date(8766))
        .and(Reference::new("l_shipdate").less_than(Datum::date(9131)))
        .and(Reference::new("l_discount").greater_than_or_equal_to(Datum::decimal_from_str("0.05")?))
        .and(Reference::new("l_discount").less_than_or_equal_to(Datum::decimal_from_str("0.07")?))
        .and(Reference::new("l_quantity").less_than(Datum::decimal_from_str("24.00")?));

    for row_selection in [false, true] {
        let mut stream = table
            .scan()
            .select(["l_shipdate", "l_discount", "l_quantity"])
            .with_filter(pred.clone())
            .with_row_selection_enabled(row_selection)
            .build()?
            .to_arrow()
            .await?;
        let mut rows = 0usize;
        while let Some(b) = stream.try_next().await? {
            rows += b.num_rows();
        }
        println!("row_selection={row_selection} => {rows} rows");
    }
    Ok(())
}
```

### Expected vs Actual Behavior

- **Expected:** Both `row_selection=false` and `row_selection=true` return the exact same matching row count (1 row in the minimal repro; `114,160` rows on TPC-H SF1 `lineitem`).
- **Actual:** `row_selection=false` returns the expected rows, whereas `row_selection=true` returns `0` rows (likely due to how Parquet page-index min/max bounds for `FIXED_LEN_BYTE_ARRAY` / `Decimal128` are compared in `get_row_selection_for_filter_predicate`).
- In `iceberg-datafusion`, `ScalarValue::Decimal128` should also be converted to `iceberg::spec::Datum` in `expr_to_predicate.rs` so Decimal predicates participate in manifest and row-group pruning.
