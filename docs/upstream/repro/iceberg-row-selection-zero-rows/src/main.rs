use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Date32Array, Decimal128Array, RecordBatch};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, Datum, NestedField, PrimitiveType, Schema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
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
            Arc::new(NestedField::required(
                1,
                "l_shipdate",
                Type::Primitive(PrimitiveType::Date),
            )),
            Arc::new(NestedField::required(
                2,
                "l_discount",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 15,
                    scale: 2,
                }),
            )),
            Arc::new(NestedField::required(
                3,
                "l_quantity",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 15,
                    scale: 2,
                }),
            )),
        ])
        .build()?;

    let table = catalog
        .create_table(
            &ns,
            TableCreation::builder()
                .name("lineitem".into())
                .schema(schema)
                .build(),
        )
        .await?;

    let arrow_schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    // Row 0 matches all predicates:
    //   l_shipdate = 1994-06-01 (8917 days since epoch)
    //   l_discount = 0.06 (6 with scale 2)
    //   l_quantity = 10.00 (1000 with scale 2)
    // Row 1 does not match any predicate.
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Date32Array::from(vec![8917, 8000])),
            Arc::new(Decimal128Array::from(vec![6i128, 10i128]).with_precision_and_scale(15, 2)?),
            Arc::new(
                Decimal128Array::from(vec![1000i128, 3000i128]).with_precision_and_scale(15, 2)?,
            ),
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
    let table = tx
        .fast_append()
        .add_data_files(files)
        .apply(tx)?
        .commit(&catalog)
        .await?;

    let pred = Reference::new("l_shipdate")
        .greater_than_or_equal_to(Datum::date(8766)) // 1994-01-01
        .and(Reference::new("l_shipdate").less_than(Datum::date(9131))) // 1995-01-01
        .and(
            Reference::new("l_discount").greater_than_or_equal_to(Datum::decimal_from_str("0.05")?),
        )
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
        println!("iceberg 0.11.0 | row_selection={row_selection} => {rows} rows");
    }

    Ok(())
}
