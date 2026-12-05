use std::{collections::HashMap, iter, sync::Arc};

use arrow_array::{
    ArrayRef, RecordBatch,
    builder::{Date32Builder, Decimal128Builder, Int32Builder, Int64Builder, StringBuilder},
};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use tpchgen::generators::{
    CustomerGenerator, LineItemGenerator, NationGenerator, OrderGenerator, PartGenerator,
    PartSuppGenerator, RegionGenerator, SupplierGenerator,
};

use crate::Scale;

pub(crate) const BATCH_ROWS: usize = 8_192;
const DECIMAL: DataType = DataType::Decimal128(15, 2);

pub(crate) struct TableData {
    pub schema: SchemaRef,
    pub batches: Box<dyn Iterator<Item = Result<RecordBatch, ArrowError>> + Send>,
}

// Keep each table's physical types, column order and row projection together.
macro_rules! data_type {
    (long) => {
        DataType::Int64
    };
    (int) => {
        DataType::Int32
    };
    (date) => {
        DataType::Date32
    };
    (cents) => {
        DECIMAL
    };
    (quantity) => {
        DECIMAL
    };
    (text) => {
        DataType::Utf8
    };
    (display) => {
        DataType::Utf8
    };
    (status) => {
        DataType::Utf8
    };
}

macro_rules! builder {
    (long) => {
        Int64Builder::with_capacity(BATCH_ROWS)
    };
    (int) => {
        Int32Builder::with_capacity(BATCH_ROWS)
    };
    (date) => {
        Date32Builder::with_capacity(BATCH_ROWS)
    };
    (cents) => {
        Decimal128Builder::with_capacity(BATCH_ROWS).with_data_type(DECIMAL)
    };
    (quantity) => {
        builder!(cents)
    };
    (text) => {
        StringBuilder::with_capacity(BATCH_ROWS, BATCH_ROWS * 24)
    };
    (display) => {
        builder!(text)
    };
    (status) => {
        builder!(text)
    };
}

macro_rules! value {
    (long, $v:expr) => {
        $v
    };
    (int, $v:expr) => {
        $v
    };
    (date, $v:expr) => {
        $v.to_unix_epoch()
    };
    (cents, $v:expr) => {
        i128::from($v.0)
    };
    // tpchgen produces a whole number here; TPC-H quantity is decimal(15,2).
    (quantity, $v:expr) => {
        i128::from($v) * 100
    };
    (text, $v:expr) => {
        $v
    };
    (display, $v:expr) => {
        $v.to_string()
    };
    (status, $v:expr) => {
        $v.as_str()
    };
}

macro_rules! table_data {
    ($name:ident, $generator:ident; $($col:ident: $kind:ident),+ $(,)?) => {
        fn $name(scale: Scale) -> TableData {
            let fields: Vec<Field> = [
                $((stringify!($col), data_type!($kind))),+
            ]
            .into_iter()
            .zip(1..)
            .map(|((name, data_type), id): (_, u32)| {
                Field::new(name, data_type, false).with_metadata(HashMap::from([
                    (PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string()),
                ]))
            })
            .collect();
            let schema = Arc::new(Schema::new(fields));
            let batch_schema = schema.clone();
            let mut rows = $generator::new(scale.as_f64(), 1, 1).iter();
            let batches = iter::from_fn(move || {
                let first = rows.next()?;
                $(let mut $col = builder!($kind);)+
                for row in iter::once(first).chain(rows.by_ref().take(BATCH_ROWS - 1)) {
                    $($col.append_value(value!($kind, row.$col));)+
                }
                Some(RecordBatch::try_new(
                    batch_schema.clone(),
                    vec![$(Arc::new($col.finish()) as ArrayRef),+],
                ))
            });
            TableData { schema, batches: Box::new(batches) }
        }
    };
}

table_data!(region, RegionGenerator;
    r_regionkey: long, r_name: text, r_comment: text,
);
table_data!(nation, NationGenerator;
    n_nationkey: long, n_name: text, n_regionkey: long, n_comment: text,
);
table_data!(supplier, SupplierGenerator;
    s_suppkey: long, s_name: display, s_address: display, s_nationkey: long,
    s_phone: display, s_acctbal: cents, s_comment: text,
);
table_data!(customer, CustomerGenerator;
    c_custkey: long, c_name: display, c_address: display, c_nationkey: long,
    c_phone: display, c_acctbal: cents, c_mktsegment: text, c_comment: text,
);
table_data!(part, PartGenerator;
    p_partkey: long, p_name: display, p_mfgr: display, p_brand: display,
    p_type: text, p_size: int, p_container: text, p_retailprice: cents, p_comment: text,
);
table_data!(partsupp, PartSuppGenerator;
    ps_partkey: long, ps_suppkey: long, ps_availqty: int, ps_supplycost: cents, ps_comment: text,
);
table_data!(orders, OrderGenerator;
    o_orderkey: long, o_custkey: long, o_orderstatus: status, o_totalprice: cents,
    o_orderdate: date, o_orderpriority: text, o_clerk: display, o_shippriority: int, o_comment: text,
);
table_data!(lineitem, LineItemGenerator;
    l_orderkey: long, l_partkey: long, l_suppkey: long, l_linenumber: int,
    l_quantity: quantity, l_extendedprice: cents, l_discount: cents, l_tax: cents,
    l_returnflag: text, l_linestatus: text, l_shipdate: date, l_commitdate: date,
    l_receiptdate: date, l_shipinstruct: text, l_shipmode: text, l_comment: text,
);

pub(crate) struct TableSpec {
    pub name: &'static str,
    pub data: fn(Scale) -> TableData,
    row_count: fn(Scale) -> u64,
}

impl TableSpec {
    pub fn expected_rows(&self, scale: Scale) -> u64 {
        (self.row_count)(scale)
    }
}

// TPC-H v3.0.1 §4.2.5 for the standard scale factors. SF0.1 is a CI
// fixture; tpchgen 4.0.0 emits 600,572 lineitems for its 150,000 orders.
pub(crate) const TABLES: [TableSpec; 8] = [
    TableSpec {
        name: "region",
        data: region,
        row_count: |_| 5,
    },
    TableSpec {
        name: "nation",
        data: nation,
        row_count: |_| 25,
    },
    TableSpec {
        name: "supplier",
        data: supplier,
        row_count: |s| 1_000 * s.tenths(),
    },
    TableSpec {
        name: "customer",
        data: customer,
        row_count: |s| 15_000 * s.tenths(),
    },
    TableSpec {
        name: "part",
        data: part,
        row_count: |s| 20_000 * s.tenths(),
    },
    TableSpec {
        name: "partsupp",
        data: partsupp,
        row_count: |s| 80_000 * s.tenths(),
    },
    TableSpec {
        name: "orders",
        data: orders,
        row_count: |s| 150_000 * s.tenths(),
    },
    TableSpec {
        name: "lineitem",
        data: lineitem,
        row_count: |s| match s {
            Scale::Sf01 => 600_572,
            Scale::Sf1 => 6_001_215,
            Scale::Sf10 => 59_986_052,
            Scale::Sf100 => 600_037_902,
        },
    },
];

#[cfg(test)]
mod tests {
    use arrow_array::{Date32Array, Decimal128Array, Int64Array};

    use super::*;

    #[test]
    fn sf1_first_lineitem_preserves_dbgen_values_and_types() {
        // First SF1 row published in tpchgen 4.0.0's documented dbgen example.
        let batch = lineitem(Scale::Sf1).batches.next().unwrap().unwrap();
        let order_key = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let quantity = batch
            .column(4)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let price = batch
            .column(5)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let ship_date = batch
            .column(10)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(order_key.value(0), 1);
        assert_eq!(batch.schema().field(4).data_type(), &DECIMAL);
        assert_eq!(quantity.value(0), 1_700);
        assert_eq!(price.value(0), 2_116_823);
        assert_eq!(ship_date.value(0), 9568);
    }
}
