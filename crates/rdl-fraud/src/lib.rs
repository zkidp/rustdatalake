//! Real-time fraud / AML benchmark harness (T33).
//!
//! Engine-independent parts of the fraud benchmark: event model, data sources, the feature
//! contract and its reference implementation, rules and scoring, the decision service, the
//! open-loop load generator, the consistency checker and the `rdl bench fraud run` skeleton.
//! The normative description of the contract is `bench/fraud/CONTRACT.md`.

use std::path::PathBuf;

use thiserror::Error;

pub mod check;
pub mod config;
pub mod contract;
pub mod event;
pub mod features;
pub mod history;
pub mod kafka;
pub mod load;
pub mod refengine;
pub mod reference;
pub mod results;
pub mod rules;
pub mod run;
pub mod serve;
pub mod source;
pub mod store;
pub mod training;
pub mod xgb;

#[derive(Debug, Error)]
pub enum FraudError {
    #[error("I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("JSON error: {0}")]
    Json(String),
    #[error("CSV error: {0}")]
    Csv(String),
    #[error("Kafka error: {0}")]
    Kafka(String),
    #[error("Redis error: {0}")]
    Redis(String),
    #[error("PostgreSQL error: {0}")]
    Pg(String),
    #[error("HTTP error: {0}")]
    Http(String),
    #[error("configuration error: {0}")]
    Config(String),
    #[error("data error: {0}")]
    Data(String),
    #[error("model error: {0}")]
    Model(String),
    #[error("command `{command}` failed: {message}")]
    Command { command: String, message: String },
    #[error("benchmark framework error: {0}")]
    Bench(#[from] rdl_bench::BenchError),
}

impl FraudError {
    pub(crate) fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }
}

impl From<serde_json::Error> for FraudError {
    fn from(e: serde_json::Error) -> Self {
        Self::Json(e.to_string())
    }
}

impl From<csv::Error> for FraudError {
    fn from(e: csv::Error) -> Self {
        Self::Csv(e.to_string())
    }
}

impl From<rskafka::client::error::Error> for FraudError {
    fn from(e: rskafka::client::error::Error) -> Self {
        Self::Kafka(e.to_string())
    }
}

impl From<redis::RedisError> for FraudError {
    fn from(e: redis::RedisError) -> Self {
        Self::Redis(e.to_string())
    }
}

impl From<tokio_postgres::Error> for FraudError {
    fn from(e: tokio_postgres::Error) -> Self {
        Self::Pg(e.to_string())
    }
}

impl From<reqwest::Error> for FraudError {
    fn from(e: reqwest::Error) -> Self {
        Self::Http(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, FraudError>;
