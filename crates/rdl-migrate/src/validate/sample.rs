//! `--level sample`: schema fingerprints and user queries, compared with the T08
//! comparator (`rdl_bench::compare`, floating-point tolerance 1e-6).

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::{ast::Statement, dialect::GenericDialect, parser::Parser};
use iceberg::spec::{PrimitiveType, Schema, Type};
use rdl_bench::compare::{OrderMode, QueryStatus, compare_results};

/// A generated fingerprint query for one table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fingerprint {
    pub sql: String,
    /// Top-level columns of nested type (struct, list, map), not fingerprinted.
    pub skipped_columns: Vec<String>,
}

/// Quote an SQL identifier for DataFusion (`"` doubled inside).
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `"catalog"."schema"."table"`.
pub fn table_reference(catalog: &str, schema: &str, table: &str) -> String {
    format!(
        "{}.{}.{}",
        quote_ident(catalog),
        quote_ident(schema),
        quote_ident(table)
    )
}

fn is_numeric(primitive: &PrimitiveType) -> bool {
    matches!(
        primitive,
        PrimitiveType::Int
            | PrimitiveType::Long
            | PrimitiveType::Float
            | PrimitiveType::Double
            | PrimitiveType::Decimal { .. }
    )
}

/// `sum` expression of a numeric column. Integers are summed as DECIMAL(38, 0) so
/// a large table cannot overflow `bigint`; floats as DOUBLE; decimals as is.
fn sum_expression(column: &str, primitive: &PrimitiveType) -> String {
    match primitive {
        PrimitiveType::Int | PrimitiveType::Long => {
            format!("sum(CAST({column} AS DECIMAL(38, 0)))")
        }
        PrimitiveType::Float | PrimitiveType::Double => format!("sum(CAST({column} AS DOUBLE))"),
        _ => format!("sum({column})"),
    }
}

/// The fingerprint query of a table: `count(*)`, then for every top-level column
/// of primitive type `count(col)`, `min(col)`, `max(col)`, and `sum(col)` for
/// numeric columns. Nested columns are skipped and reported.
pub fn fingerprint_query(table: &str, schema: &Schema) -> Fingerprint {
    let mut expressions = vec!["count(*)".to_owned()];
    let mut skipped_columns = Vec::new();
    for field in schema.as_struct().fields() {
        let column = quote_ident(&field.name);
        match field.field_type.as_ref() {
            Type::Primitive(primitive) => {
                expressions.push(format!("count({column})"));
                expressions.push(format!("min({column})"));
                expressions.push(format!("max({column})"));
                if is_numeric(primitive) {
                    expressions.push(sum_expression(&column, primitive));
                }
            }
            _ => skipped_columns.push(field.name.clone()),
        }
    }
    let select: Vec<String> = expressions
        .iter()
        .enumerate()
        .map(|(index, expression)| format!("{expression} AS f{index}"))
        .collect();
    Fingerprint {
        sql: format!("SELECT {} FROM {table}", select.join(", ")),
        skipped_columns,
    }
}

/// Row order is significant when the outermost query has `ORDER BY`. Text that does
/// not parse is compared unordered (the engines then report the parse error).
pub fn order_mode(sql: &str) -> OrderMode {
    match Parser::parse_sql(&GenericDialect {}, sql).as_deref() {
        Ok([Statement::Query(query)]) if query.order_by.is_some() => OrderMode::Ordered,
        _ => OrderMode::Unordered,
    }
}

/// Compare the results of one query from both sides (source is the expected side).
pub fn compare_batches(
    source: &[RecordBatch],
    target: &[RecordBatch],
    order: OrderMode,
) -> QueryStatus {
    let convert = |side: &str, batches: &[RecordBatch]| {
        rdl_bench::adapter::from_arrow_batches(batches)
            .map_err(|error| format!("{side} result: {error}"))
    };
    match (convert("source", source), convert("target", target)) {
        (Ok(expected), Ok(actual)) => compare_results(&expected, &actual, order),
        (Err(error), _) | (_, Err(error)) => QueryStatus::Fail { error },
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::{
        arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray},
        arrow::datatypes::{DataType, Field, Schema as ArrowSchema},
        datasource::MemTable,
        prelude::SessionContext,
    };
    use iceberg::spec::{ListType, NestedField, StructType};

    use super::*;

    /// One column of every Iceberg primitive type, plus nested columns.
    fn all_types_schema() -> Schema {
        let mut fields = Vec::new();
        let primitives = [
            ("c_bool", PrimitiveType::Boolean),
            ("c_int", PrimitiveType::Int),
            ("c_long", PrimitiveType::Long),
            ("c_float", PrimitiveType::Float),
            ("c_double", PrimitiveType::Double),
            (
                "c_decimal",
                PrimitiveType::Decimal {
                    precision: 15,
                    scale: 2,
                },
            ),
            ("c_date", PrimitiveType::Date),
            ("c_time", PrimitiveType::Time),
            ("c_ts", PrimitiveType::Timestamp),
            ("c_tstz", PrimitiveType::Timestamptz),
            ("c_ts_ns", PrimitiveType::TimestampNs),
            ("c_tstz_ns", PrimitiveType::TimestamptzNs),
            ("c_string", PrimitiveType::String),
            ("c_uuid", PrimitiveType::Uuid),
            ("c_fixed", PrimitiveType::Fixed(4)),
            ("c_binary", PrimitiveType::Binary),
            ("we\"ird", PrimitiveType::Long),
        ];
        let mut id = 1;
        for (name, primitive) in primitives {
            fields.push(Arc::new(NestedField::optional(
                id,
                name,
                Type::Primitive(primitive),
            )));
            id += 1;
        }
        fields.push(Arc::new(NestedField::optional(
            id,
            "c_struct",
            Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                id + 1,
                "x",
                Type::Primitive(PrimitiveType::Int),
            ))])),
        )));
        fields.push(Arc::new(NestedField::optional(
            id + 2,
            "c_list",
            Type::List(ListType::new(Arc::new(NestedField::list_element(
                id + 3,
                Type::Primitive(PrimitiveType::Int),
                false,
            )))),
        )));
        Schema::builder()
            .with_fields(fields)
            .build()
            .expect("valid test schema")
    }

    #[test]
    fn fingerprint_covers_every_primitive_type_and_skips_nested_columns() {
        let schema = all_types_schema();
        let fingerprint = fingerprint_query(&table_reference("lake", "demo", "t"), &schema);
        assert_eq!(fingerprint.skipped_columns, vec!["c_struct", "c_list"]);
        let sql = &fingerprint.sql;
        assert!(sql.starts_with("SELECT count(*) AS f0, "), "{sql}");
        assert!(sql.ends_with(r#" FROM "lake"."demo"."t""#), "{sql}");
        for column in [
            "c_bool",
            "c_string",
            "c_uuid",
            "c_binary",
            "c_time",
            "c_tstz_ns",
        ] {
            assert!(sql.contains(&format!("min(\"{column}\")")), "{column}");
            assert!(sql.contains(&format!("max(\"{column}\")")), "{column}");
            assert!(sql.contains(&format!("count(\"{column}\")")), "{column}");
            assert!(!sql.contains(&format!("sum(\"{column}\")")), "{column}");
        }
        assert!(sql.contains(r#"sum(CAST("c_int" AS DECIMAL(38, 0)))"#));
        assert!(sql.contains(r#"sum(CAST("c_long" AS DECIMAL(38, 0)))"#));
        assert!(sql.contains(r#"sum(CAST("c_double" AS DOUBLE))"#));
        assert!(sql.contains(r#"sum(CAST("c_float" AS DOUBLE))"#));
        assert!(sql.contains(r#"sum("c_decimal")"#));
        assert!(sql.contains(r#"min("we""ird")"#));
        assert!(!sql.contains("c_struct") && !sql.contains("c_list"));
        // 1 + 17 primitive columns * 3 + 6 numeric sums.
        assert_eq!(sql.matches(" AS f").count(), 1 + 17 * 3 + 6);
    }

    /// The generated SQL must plan and run in DataFusion on the Arrow types that
    /// iceberg-rust maps each Iceberg type to.
    #[tokio::test]
    async fn fingerprint_runs_in_datafusion_for_every_type() {
        let schema = all_types_schema();
        let arrow = iceberg::arrow::schema_to_arrow_schema(&schema).expect("arrow schema");
        let table = MemTable::try_new(Arc::new(arrow), vec![vec![]]).expect("mem table");
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(table)).expect("register");
        let fingerprint = fingerprint_query("t", &schema);
        let batches = ctx
            .sql(&fingerprint.sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute");
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    }

    #[test]
    fn order_mode_follows_the_outer_order_by() {
        assert_eq!(
            order_mode("select a from t order by a;"),
            OrderMode::Ordered
        );
        assert_eq!(
            order_mode("-- c\nselect a from (select a from t order by a) s"),
            OrderMode::Unordered
        );
        assert_eq!(order_mode("select a from t"), OrderMode::Unordered);
        assert_eq!(order_mode("not sql"), OrderMode::Unordered);
    }

    fn batch(ids: &[i64], amounts: &[f64], names: &[&str]) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Float64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Float64Array::from(amounts.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ];
        RecordBatch::try_new(schema, columns).expect("batch")
    }

    #[test]
    fn results_are_compared_with_the_t08_tolerance() {
        let source = [batch(&[1, 2], &[1.0, 1_000_000.0], &["a", "b"])];
        let close = [batch(&[1, 2], &[1.0, 1_000_000.5], &["a", "b"])];
        assert!(compare_batches(&source, &close, OrderMode::Ordered).is_match());
        let far = [batch(&[1, 2], &[1.0, 1_000_100.0], &["a", "b"])];
        assert!(!compare_batches(&source, &far, OrderMode::Ordered).is_match());
        let swapped = [batch(&[2, 1], &[1_000_000.0, 1.0], &["b", "a"])];
        assert!(compare_batches(&source, &swapped, OrderMode::Unordered).is_match());
        assert!(!compare_batches(&source, &swapped, OrderMode::Ordered).is_match());
        let fewer = [batch(&[1], &[1.0], &["a"])];
        assert!(!compare_batches(&source, &fewer, OrderMode::Unordered).is_match());
        let integer_off = [batch(&[1, 3], &[1.0, 1_000_000.0], &["a", "b"])];
        assert!(!compare_batches(&source, &integer_off, OrderMode::Ordered).is_match());
    }
}
