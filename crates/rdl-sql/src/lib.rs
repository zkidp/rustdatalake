use std::{io::Write, sync::Arc, time::Instant};

use datafusion::{error::DataFusionError, physical_plan::collect, prelude::SessionConfig};
use rdl_common::Config;
use thiserror::Error;

pub use datafusion::{arrow, parquet, prelude::SessionContext, sql::sqlparser};

use arrow::{error::ArrowError, record_batch::RecordBatch};

mod lakekeeper;
mod parallel_scan;

pub use lakekeeper::connect_catalog;

#[derive(Debug, Error)]
pub enum SqlError {
    #[error("Lakekeeper / Iceberg: {0}")]
    Catalog(#[from] iceberg::Error),
    #[error("DataFusion: {0}")]
    Query(#[from] DataFusionError),
    #[error("cannot format the query results: {0}")]
    Format(#[from] ArrowError),
    #[error("cannot write the query results: {0}")]
    Output(#[from] std::io::Error),
}

pub async fn connect(config: &Config) -> Result<SessionContext, SqlError> {
    let catalog = connect_catalog(config).await?;
    let provider =
        parallel_scan::ParallelIcebergCatalogProvider::try_new(Arc::new(catalog)).await?;
    let session_config = SessionConfig::new()
        .with_create_default_catalog_and_schema(false)
        .with_default_catalog_and_schema(&config.warehouse, &config.namespace)
        .with_information_schema(true);
    let ctx = SessionContext::new_with_config(session_config);
    ctx.register_catalog(&config.warehouse, Arc::new(provider));
    Ok(ctx)
}

pub struct QueryResult {
    pub batches: Vec<RecordBatch>,
    pub plan_ms: f64,
    pub exec_ms: f64,
}

pub async fn run_query(ctx: &SessionContext, sql: &str) -> Result<QueryResult, SqlError> {
    let planning = Instant::now();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let plan_ms = planning.elapsed().as_secs_f64() * 1_000.0;

    let execution = Instant::now();
    let schema = plan.schema();
    let mut batches = collect(plan, ctx.task_ctx()).await?;
    let exec_ms = execution.elapsed().as_secs_f64() * 1_000.0;
    if batches.is_empty() {
        batches.push(RecordBatch::new_empty(schema));
    }
    Ok(QueryResult {
        batches,
        plan_ms,
        exec_ms,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OutputFormat {
    Table,
    Csv,
    Json,
}

pub fn write_results(
    batches: &[RecordBatch],
    format: OutputFormat,
    mut output: impl Write,
) -> Result<(), SqlError> {
    match format {
        OutputFormat::Table => writeln!(
            output,
            "{}",
            arrow::util::pretty::pretty_format_batches(batches)?
        )?,
        OutputFormat::Csv => {
            let mut writer = arrow::csv::WriterBuilder::new()
                .with_header(true)
                .build(&mut output);
            for batch in batches {
                writer.write(batch)?;
            }
        }
        OutputFormat::Json => {
            let mut writer = arrow::json::ArrayWriter::new(&mut output);
            for batch in batches {
                writer.write(batch)?;
            }
            writer.finish()?;
            writeln!(output)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    #[test]
    fn output_formats() -> Result<(), SqlError> {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("label", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(StringArray::from(vec!["a,b"])),
            ],
        )?;
        let mut result = Vec::new();
        write_results(
            std::slice::from_ref(&batch),
            OutputFormat::Table,
            &mut result,
        )?;
        let table = String::from_utf8_lossy(&result);
        assert!(table.contains("| id") && table.contains("| 3") && table.contains("a,b"));
        result.clear();
        write_results(std::slice::from_ref(&batch), OutputFormat::Csv, &mut result)?;
        assert_eq!(result, b"id,label\n3,\"a,b\"\n");
        result.clear();
        write_results(&[batch], OutputFormat::Json, &mut result)?;
        assert_eq!(result, b"[{\"id\":3,\"label\":\"a,b\"}]\n");
        Ok(())
    }
}
