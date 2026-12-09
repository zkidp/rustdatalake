use std::path::PathBuf;

use thiserror::Error;

pub mod adapter;
pub mod bank;
pub mod compare;
pub mod fraud_report;
pub mod manifest;
pub mod plan;
pub mod profile;
pub mod report;
pub mod runner;
pub mod sampler;
pub mod spark;
pub mod summary;
pub mod tpch;
pub mod versions;
pub mod worker;
pub mod workload;

pub use adapter::{from_arrow_batches, from_delimited_text, from_spark_tsv, from_tpch_answer};
pub use compare::{
    Cell, ColumnType, OrderMode, QueryStatus, ResultSet, Tolerance, compare_results,
    compare_results_with_tolerance,
};
pub use manifest::{
    ArtifactSizeRecord, BackfillOutcome, DataFusionObservation, DataFusionRuntimeInfo,
    DiagnosticEvent, ImageManifestBlobs, ImageRecord, MachineInfo, Manifest, ParsedImageRef,
    RawOutputRecord, SeedingExecutionInfo, StackImageSpec, StackJTimingInfo, backfill_image_sizes,
    deduplicated_compressed_bytes, fetch_artifact_content_length, fetch_image_compressed_blobs,
    fetch_image_compressed_size, inspect_images_compressed, parse_image_manifest_blobs,
    parse_image_reference, resolve_stack_image_specs, rewrite_summary_csv_image_sizes,
    select_linux_amd64_manifest,
};
pub use plan::{BenchPlan, ScheduledRun, StackConfig, StackKind, StackSelection, StackTarget};
pub use profile::{BenchProfile, ResourceLimits, ServiceLimit};
pub use report::{
    ComparisonReport, DEVIATION_THRESHOLD_PCT, GeneratedReport, LoadedRun, QueryComparisonRow,
    ReportOptions, WarmRoundComparisonRow, compare_runs, format_comparison_markdown,
    generate_report, load_run,
};
pub use runner::{BenchOptions, BenchOutcome, PreparedBench, prepare_bench, run_prepared_bench};
pub use sampler::{
    ContainerTarget, DockerStatsSample, PhaseSamplingHandle, ResourceSample, ResourceSampler,
    SamplerKind, discover_container_by_name, parse_cgroup_cpu_stat, parse_cgroup_memory_current,
    parse_docker_stats_line, parse_human_bytes, parse_proc_cgroup_v2_path, read_cgroup_limits,
    sampler_kind_for,
};
pub use spark::{
    FilteredLineKind, FilteredSparkLine, FramedSparkOutput, SparkQueryOutput, SparkSession,
    detect_spark_error, extract_time_taken_ms, is_spark_log_line, is_spark_prompt_line,
    normalize_statement_termination, parse_framed_spark_stdout,
};
pub use summary::{
    QueryRecord, RunSummaryInput, Stats, SummaryRow, compute_summary_row, format_summary_table,
    write_queries_csv, write_resources_csv, write_summary_csv,
};
pub use tpch::{
    ANSWERS_MIRROR_COMMIT, ANSWERS_MIRROR_REPO, QUERY_TIMEOUT, TPCH_QUERIES, TpchQuery,
    default_answers_dir, ensure_sf1_answer, ensure_sf1_answer_with_client, load_query_sql,
    load_verified_answer_file, query_by_id, verify_sha256,
};
pub use versions::LockedImages;
pub use worker::{
    WorkerContainerSpec, WorkerEvent, WorkerRoundPlan, WorkerSchedule, remove_worker_container,
    run_worker_probe, run_worker_schedule, spawn_worker_container, worker_container_name,
};
pub use workload::Workload;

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
    #[error("configuration error: {0}")]
    Config(String),
    #[error("resource sample parse error: {0}")]
    ParseSample(String),
    #[error("command `{command}` failed: {message}")]
    Command { command: String, message: String },
    #[error("CSV serialization error: {0}")]
    Csv(String),
    #[error("JSON serialization error: {0}")]
    Json(String),
    #[error("Spark session error: {0}")]
    Spark(String),
    #[error("report generation error: {0}")]
    Report(String),
    #[error("lakehouse initialization error: {0}")]
    Init(#[from] rdl_init::InitError),
    #[error("SQL execution error: {0}")]
    Sql(#[from] rdl_sql::SqlError),
    #[error("data loader error: {0}")]
    Loader(#[from] rdl_loader::LoaderError),
}
