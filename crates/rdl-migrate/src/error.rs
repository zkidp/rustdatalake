use std::path::PathBuf;

use thiserror::Error;

/// Errors that abort a `plan` or `run` (exit code 1).
///
/// Per-table problems that only make a table unmigratable are not errors: they are
/// recorded in the plan or run report as `blocked`, `stale`, and so on.
#[derive(Debug, Error)]
pub enum MigrateError {
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("{path}: line {line}: {message}")]
    TablesFile {
        path: PathBuf,
        line: usize,
        message: String,
    },
    #[error("cannot read {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("Hive Metastore {operation}: {message}")]
    Hms {
        operation: &'static str,
        message: String,
    },
    #[error("source storage: {0}")]
    Source(String),
    #[error("target storage: {0}")]
    Target(String),
    #[error("Lakekeeper {operation}: {message}")]
    Catalog {
        operation: &'static str,
        message: String,
    },
    #[error(transparent)]
    Init(#[from] rdl_init::InitError),
    #[error("plan file {path}: {message}")]
    PlanFile { path: PathBuf, message: String },
    #[error("missing environment variable {0}")]
    MissingEnv(&'static str),
    #[error("RDL_MIGRATE_FAIL_AFTER_OBJECTS={0} reached (test-only failure injection)")]
    InjectedFailure(u64),
}

pub type Result<T, E = MigrateError> = std::result::Result<T, E>;

/// Outcome of a single object-store operation.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum StoreError {
    #[error("object not found")]
    NotFound,
    #[error("precondition failed")]
    PreconditionFailed,
    #[error("hdfs-auth: {0}")]
    HdfsAuth(String),
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    Other(String),
}
