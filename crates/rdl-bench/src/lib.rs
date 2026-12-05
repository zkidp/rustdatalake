use std::path::PathBuf;

use thiserror::Error;

pub mod adapter;
pub mod compare;
pub mod tpch;

pub use adapter::{from_arrow_batches, from_delimited_text, from_spark_tsv, from_tpch_answer};
pub use compare::{
    Cell, ColumnType, OrderMode, QueryStatus, ResultSet, Tolerance, compare_results,
    compare_results_with_tolerance,
};
pub use tpch::{
    ANSWERS_MIRROR_COMMIT, ANSWERS_MIRROR_REPO, QUERY_TIMEOUT, TPCH_QUERIES, TpchQuery,
    default_answers_dir, ensure_sf1_answer, ensure_sf1_answer_with_client, load_query_sql,
    load_verified_answer_file, query_by_id, verify_sha256,
};

#[derive(Debug, Error)]
pub enum BenchError {
    #[error("Arrow conversion error: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("HTTP error fetching {url}: {source}")]
    Http {
        url: String,
        #[source]
        source: reqwest::Error,
    },
    #[error("HTTP status {status} fetching {url}")]
    HttpStatus {
        url: String,
        status: reqwest::StatusCode,
    },
    #[error("I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("answer file {path} is not valid UTF-8: {source}")]
    Utf8 {
        path: PathBuf,
        #[source]
        source: std::string::FromUtf8Error,
    },
    #[error("SHA-256 mismatch for {file}: expected {expected}, got {actual}")]
    ChecksumMismatch {
        file: String,
        expected: String,
        actual: String,
    },
    #[error("malformed result row {row}: {message}")]
    ParseRow { row: usize, message: String },
    #[error("cannot convert empty RecordBatch slice without schema")]
    EmptyBatches,
    #[error("inconsistent column count across RecordBatches: expected {expected}, got {actual}")]
    BatchColumnMismatch { expected: usize, actual: usize },
    #[error("unknown TPC-H query id {0} (expected 1..=22)")]
    UnknownQuery(u8),
}
