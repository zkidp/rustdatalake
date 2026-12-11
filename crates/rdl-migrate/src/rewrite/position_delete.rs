//! Position delete files (Parquet): map the `file_path` column, keep everything else
//! (row order, `pos`, the Parquet schema with its field ids, per-column compression).

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, LargeStringArray, RecordBatch, StringArray, StringViewArray};
use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use parquet::{
    arrow::{
        ArrowWriter, ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder,
        arrow_writer::ArrowWriterOptions,
    },
    file::{
        metadata::{ParquetMetaData, ParquetMetaDataReader},
        properties::WriterProperties,
    },
    schema::types::ColumnPath,
};

use super::RewriteError;
use crate::{error::StoreError, location::ObjectUri, mapping::PathMapping, store::SourceStore};

/// Reserved field id of the `file_path` column.
pub const FILE_PATH_FIELD_ID: i32 = 2_147_483_546;
/// Reserved field id of the `pos` column.
pub const POS_FIELD_ID: i32 = 2_147_483_545;
/// Reserved field id of the optional `row` column.
pub const ROW_FIELD_ID: i32 = 2_147_483_544;

const FIELD_ID_KEY: &str = "PARQUET:field_id";
const FOOTER_TAIL: u64 = 8;
const MAGIC: &[u8; 4] = b"PAR1";

fn parquet_error(error: impl std::fmt::Display) -> RewriteError {
    RewriteError::Invalid(format!("position delete file: {error}"))
}

fn field_index(schema: &Schema, id: i32, name: &str) -> Option<usize> {
    let id = id.to_string();
    schema
        .fields()
        .iter()
        .position(|field| field.metadata().get(FIELD_ID_KEY) == Some(&id))
        .or_else(|| schema.index_of(name).ok())
}

fn writer_properties(metadata: &ParquetMetaData) -> WriterProperties {
    let mut builder = WriterProperties::builder()
        .set_key_value_metadata(metadata.file_metadata().key_value_metadata().cloned());
    if let Some(group) = metadata.row_groups().first() {
        for column in group.columns() {
            builder =
                builder.set_column_compression(column.column_path().clone(), column.compression());
        }
    }
    builder.build()
}

fn map_column(column: &ArrayRef, mapping: &PathMapping) -> Result<ArrayRef, RewriteError> {
    let mapped = |value: Option<&str>| match value {
        Some(path) => mapping
            .map(path)
            .map(Some)
            .ok_or_else(|| RewriteError::Unmapped(path.to_owned())),
        None => Ok(None),
    };
    Ok(match column.data_type() {
        DataType::Utf8 => {
            let array = column
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| parquet_error("file_path is not a string array"))?;
            Arc::new(
                array
                    .iter()
                    .map(mapped)
                    .collect::<Result<StringArray, _>>()?,
            )
        }
        DataType::LargeUtf8 => {
            let array = column
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| parquet_error("file_path is not a string array"))?;
            Arc::new(
                array
                    .iter()
                    .map(mapped)
                    .collect::<Result<LargeStringArray, _>>()?,
            )
        }
        DataType::Utf8View => {
            let array = column
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| parquet_error("file_path is not a string array"))?;
            Arc::new(
                array
                    .iter()
                    .map(mapped)
                    .collect::<Result<StringViewArray, _>>()?,
            )
        }
        other => return Err(parquet_error(format!("file_path has type {other}"))),
    })
}

fn has_row_data(batch: &RecordBatch, index: usize) -> bool {
    let column = batch.column(index);
    column.null_count() != column.len()
}

/// Rewrite a position delete file. Fails with
/// `Unsupported("pos-delete-row-data")` if the `row` column holds any value.
pub fn rewrite_position_delete(
    bytes: Bytes,
    mapping: &PathMapping,
) -> Result<Vec<u8>, RewriteError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(parquet_error)?;
    let schema = builder.schema().clone();
    let properties = writer_properties(builder.metadata());
    let path_index = field_index(&schema, FILE_PATH_FIELD_ID, "file_path")
        .ok_or_else(|| parquet_error("no file_path column"))?;
    let row_index = field_index(&schema, ROW_FIELD_ID, "row");
    let reader = builder.build().map_err(parquet_error)?;
    let options = ArrowWriterOptions::new()
        .with_properties(properties)
        .with_skip_arrow_metadata(true);
    let mut writer = ArrowWriter::try_new_with_options(Vec::new(), schema.clone(), options)
        .map_err(parquet_error)?;
    for batch in reader {
        let batch = batch.map_err(parquet_error)?;
        if row_index.is_some_and(|index| has_row_data(&batch, index)) {
            return Err(RewriteError::Unsupported("pos-delete-row-data".into()));
        }
        let mut columns = batch.columns().to_vec();
        columns[path_index] = map_column(&columns[path_index], mapping)?;
        let rewritten = RecordBatch::try_new(schema.clone(), columns).map_err(parquet_error)?;
        writer.write(&rewritten).map_err(parquet_error)?;
    }
    writer.into_inner().map_err(parquet_error)
}

/// Result of the planning-time `row` column check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowCheck {
    pub has_row_data: bool,
    /// Bytes read from the source: the footer, plus the whole file when it has a `row` column.
    pub bytes_read: u64,
}

/// Read the footer of a position delete file and, only if it has a `row` column,
/// the file itself, to find out whether `row` holds data (D8 point 4).
pub async fn check_row_data(
    store: &dyn SourceStore,
    path: &str,
    size: u64,
) -> Result<RowCheck, StoreError> {
    let uri = ObjectUri::parse(path)
        .ok_or_else(|| StoreError::Other(format!("position delete file {path}: invalid URI")))?;
    if size < FOOTER_TAIL + MAGIC.len() as u64 {
        return Err(StoreError::Other(format!(
            "position delete file {path} is too small"
        )));
    }
    let tail = store
        .get_range_uri(&uri, size - FOOTER_TAIL, FOOTER_TAIL)
        .await?;
    if tail.len() != FOOTER_TAIL as usize || &tail[4..8] != MAGIC {
        return Err(StoreError::Other(format!(
            "position delete file {path}: not a Parquet file"
        )));
    }
    let footer_len = u64::from(u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]));
    if footer_len + FOOTER_TAIL > size {
        return Err(StoreError::Other(format!(
            "position delete file {path}: invalid footer length"
        )));
    }
    let footer = store
        .get_range_uri(&uri, size - FOOTER_TAIL - footer_len, footer_len)
        .await?;
    let mut bytes_read = FOOTER_TAIL + footer.len() as u64;
    let metadata = ParquetMetaDataReader::decode_metadata(&footer)
        .map_err(|error| StoreError::Other(format!("position delete file {path}: {error}")))?;
    let descriptor = metadata.file_metadata().schema_descr();
    let row_root = descriptor
        .root_schema()
        .get_fields()
        .iter()
        .position(|field| {
            let info = field.get_basic_info();
            (info.has_id() && info.id() == ROW_FIELD_ID) || field.name() == "row"
        });
    let Some(root) = row_root else {
        return Ok(RowCheck {
            has_row_data: false,
            bytes_read,
        });
    };
    let body = store.get_uri(&uri).await?;
    bytes_read += body.len() as u64;
    let builder = ParquetRecordBatchReaderBuilder::try_new(body)
        .map_err(|error| StoreError::Other(format!("position delete file {path}: {error}")))?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), [root]);
    let reader = builder
        .with_projection(mask)
        .build()
        .map_err(|error| StoreError::Other(format!("position delete file {path}: {error}")))?;
    for batch in reader {
        let batch = batch
            .map_err(|error| StoreError::Other(format!("position delete file {path}: {error}")))?;
        if batch.num_columns() > 0 && has_row_data(&batch, 0) {
            return Ok(RowCheck {
                has_row_data: true,
                bytes_read,
            });
        }
    }
    Ok(RowCheck {
        has_row_data: false,
        bytes_read,
    })
}

/// Compression codec of every column chunk, in file order (for tests and reports).
pub fn column_compressions(bytes: Bytes) -> Result<Vec<(ColumnPath, String)>, RewriteError> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(parquet_error)?;
    Ok(reader
        .metadata()
        .row_groups()
        .iter()
        .flat_map(|group| group.columns())
        .map(|column| {
            (
                column.column_path().clone(),
                format!("{:?}", column.compression()),
            )
        })
        .collect())
}
