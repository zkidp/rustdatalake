use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;

use crate::{
    BenchError,
    compare::{Cell, ColumnType, ResultSet},
};

/// Convert Arrow [`RecordBatch`] results (e.g. from DataFusion / `rdl-sql`) into an
/// engine-agnostic [`ResultSet`].
pub fn from_arrow_batches(batches: &[RecordBatch]) -> Result<ResultSet, BenchError> {
    let first = batches.first().ok_or(BenchError::EmptyBatches)?;
    let schema = first.schema();
    let columns: Vec<ColumnType> = schema
        .fields()
        .iter()
        .map(|field| arrow_type_to_column_type(field.data_type()))
        .collect();
    let col_count = columns.len();

    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut rows = Vec::with_capacity(total_rows);
    let options = FormatOptions::default();

    for batch in batches {
        if batch.num_columns() != col_count {
            return Err(BenchError::BatchColumnMismatch {
                expected: col_count,
                actual: batch.num_columns(),
            });
        }
        if batch.num_rows() == 0 {
            continue;
        }
        let formatters: Vec<ArrayFormatter<'_>> = batch
            .columns()
            .iter()
            .map(|col| ArrayFormatter::try_new(col.as_ref(), &options))
            .collect::<Result<_, _>>()?;

        for row_idx in 0..batch.num_rows() {
            let mut cells = Vec::with_capacity(col_count);
            for (col_idx, col) in batch.columns().iter().enumerate() {
                if col.is_null(row_idx) {
                    cells.push(Cell::Null);
                } else {
                    cells.push(Cell::Value(formatters[col_idx].value(row_idx).to_string()));
                }
            }
            rows.push(cells);
        }
    }

    Ok(ResultSet::new(columns, rows))
}

/// Parse an official TPC-H `q*.out` answer file (pipe-delimited with 1 header line).
pub fn from_tpch_answer(text: &str, columns: &[ColumnType]) -> Result<ResultSet, BenchError> {
    from_delimited_text(text, '|', true, columns, None)
}

/// Parse Spark SQL tab-separated output (Stack J adapter).
///
/// Spark format conventions (tab delimiter, `NULL` literal for null values) are handled
/// strictly inside this adapter without modifying the reference answers.
pub fn from_spark_tsv(
    text: &str,
    columns: &[ColumnType],
    has_header: bool,
) -> Result<ResultSet, BenchError> {
    from_delimited_text(text, '\t', has_header, columns, Some("NULL"))
}

/// Parse delimited text output into an engine-agnostic [`ResultSet`].
pub fn from_delimited_text(
    text: &str,
    delimiter: char,
    has_header: bool,
    columns: &[ColumnType],
    null_token: Option<&str>,
) -> Result<ResultSet, BenchError> {
    let mut lines = text.lines();
    if has_header && lines.next().is_none() {
        return Err(BenchError::ParseRow {
            row: 0,
            message: "missing header line".to_owned(),
        });
    }

    let expected_cols = columns.len();
    let mut rows = Vec::new();
    for (idx, line) in lines.enumerate() {
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split(delimiter).collect();
        if parts.len() != expected_cols {
            return Err(BenchError::ParseRow {
                row: idx,
                message: format!("expected {expected_cols} columns, got {}", parts.len()),
            });
        }
        let cells = parts
            .into_iter()
            .map(|raw| match null_token {
                Some(token) if raw == token => Cell::Null,
                _ => Cell::Value(raw.to_owned()),
            })
            .collect();
        rows.push(cells);
    }

    Ok(ResultSet::new(columns.to_vec(), rows))
}

fn arrow_type_to_column_type(data_type: &DataType) -> ColumnType {
    match data_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => ColumnType::Integer,
        DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => ColumnType::Numeric,
        DataType::Date32 | DataType::Date64 => ColumnType::Date,
        _ => ColumnType::Text,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Date32Array, Decimal128Array, Int64Array, StringArray};
    use arrow_schema::{Field, Schema};

    use super::*;
    use crate::compare::{OrderMode, QueryStatus, compare_results};

    #[test]
    fn arrow_batches_compare_against_tpch_answer() -> Result<(), BenchError> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("l_orderkey", DataType::Int64, false),
            Field::new("revenue", DataType::Decimal128(18, 4), false),
            Field::new("o_orderdate", DataType::Date32, false),
            Field::new("o_shippriority", DataType::Int64, false),
        ]));
        // 1995-03-05 is 9194 days since 1970-01-01
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![2_456_423])) as ArrayRef,
                Arc::new(
                    Decimal128Array::from(vec![4_061_810_111_i128])
                        .with_precision_and_scale(18, 4)?,
                ) as ArrayRef,
                Arc::new(Date32Array::from(vec![9_194])) as ArrayRef,
                Arc::new(Int64Array::from(vec![0])) as ArrayRef,
            ],
        )?;

        let actual = from_arrow_batches(&[batch])?;
        let answer_text = "\
l_orderkey            |revenue                                  |o_orderdat|o_shippriority      \n\
               2456423|406181.01|1995-03-05|                   0\n";
        let expected = from_tpch_answer(
            answer_text,
            &[
                ColumnType::Integer,
                ColumnType::Numeric,
                ColumnType::Date,
                ColumnType::Integer,
            ],
        )?;

        assert_eq!(
            compare_results(&expected, &actual, OrderMode::Ordered),
            QueryStatus::Match
        );
        Ok(())
    }

    #[test]
    fn spark_tsv_adapter_handles_nulls_and_compares_against_answer() -> Result<(), BenchError> {
        let cols = [ColumnType::Text, ColumnType::Integer, ColumnType::Numeric];
        let expected = from_tpch_answer(
            "s_name|cnt|rev\nSupplier#000008449       |    8449|1772627.21\n",
            &cols,
        )?;
        let spark_out = "Supplier#000008449\t8449\t1.7726272087E6\n";
        let actual = from_spark_tsv(spark_out, &cols, false)?;
        assert_eq!(
            compare_results(&expected, &actual, OrderMode::Ordered),
            QueryStatus::Match
        );

        let spark_null = "NULL\t1\t2.0\n";
        let parsed_null = from_spark_tsv(spark_null, &cols, false)?;
        assert_eq!(parsed_null.rows[0][0], Cell::Null);
        Ok(())
    }

    #[test]
    fn arrow_null_values_become_cell_null() -> Result<(), BenchError> {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![Some("ok"), None])) as ArrayRef],
        )?;
        let parsed = from_arrow_batches(&[batch])?;
        assert_eq!(
            parsed.rows,
            vec![vec![Cell::Value("ok".into())], vec![Cell::Null]]
        );
        Ok(())
    }
}
