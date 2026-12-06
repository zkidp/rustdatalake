use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    net::{SocketAddr, TcpListener as StdTcpListener},
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use datafusion::{
    datasource::{
        file_format::parquet::ParquetFormat,
        listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
    },
    physical_plan::collect,
    prelude::{SessionConfig, SessionContext},
};
use futures::TryStreamExt;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, body::Incoming, service::service_fn};
use hyper_util::rt::TokioIo;
use iceberg::{
    Catalog, NamespaceIdent, TableCreation, TableIdent,
    expr::Reference,
    spec::{DataFileFormat, Datum, Schema as IcebergSchema},
    transaction::{ApplyTransactionAction, Transaction},
    writer::{
        IcebergWriter, IcebergWriterBuilder,
        base_writer::data_file_writer::DataFileWriterBuilder,
        file_writer::{
            ParquetWriterBuilder,
            location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
            rolling_writer::RollingFileWriterBuilder,
        },
    },
};
use object_store::aws::AmazonS3Builder;
use parquet::{
    arrow::arrow_reader::ParquetRecordBatchReaderBuilder,
    basic::{Compression as ParquetCompression, ZstdLevel},
    file::{
        properties::WriterProperties,
        reader::{FileReader, SerializedFileReader},
    },
};
use rdl_bench::{
    QUERY_TIMEOUT, QueryStatus, TPCH_QUERIES, TpchQuery, compare_results, default_answers_dir,
    ensure_sf1_answer_with_client, from_arrow_batches, from_tpch_answer, load_query_sql,
};
use rdl_common::Config;
use rdl_loader::{DEFAULT_TARGET_FILE_SIZE, Scale, WriteOptions};
use tokio::net::{TcpListener, TcpStream};
use url::Url;

const LOCK: &str = include_str!("../../../versions.lock");
const TABLES: [&str; 8] = [
    "region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem",
];
const TARGET_QUERY_IDS: [u8; 6] = [1, 3, 6, 9, 18, 21];
const WARM_RUNS: usize = 3;
const DEFAULT_RG_NAMESPACE: &str = "demo_default_rg";
const LEGACY_RG_NAMESPACE: &str = "demo_before_8k";
const LEGACY_MAX_RG_ROWS: usize = 8_192;

#[derive(Clone, Copy, Debug)]
struct ModeSpec {
    label: &'static str,
    description: &'static str,
}

#[derive(Debug)]
struct QueryTiming {
    query_label: String,
    cold_ms: f64,
    warm_runs_ms: Vec<f64>,
    warm_median_ms: f64,
    warm_min_ms: f64,
    warm_max_ms: f64,
    plan_median_ms: f64,
    status: QueryStatus,
}

#[derive(Debug)]
struct ModeResults {
    spec: ModeSpec,
    timings: Vec<QueryTiming>,
}

#[derive(Debug)]
struct TableDataset {
    s3_paths: HashMap<String, Vec<String>>,
    local_dir: PathBuf,
}

#[derive(Debug)]
struct ParquetFileStats {
    file_name: String,
    file_bytes: u64,
    footer_bytes: u32,
    row_groups: usize,
    total_rows: i64,
    min_rg_rows: i64,
    max_rg_rows: i64,
    avg_rg_rows: f64,
    min_rg_compressed_bytes: i64,
    max_rg_compressed_bytes: i64,
    avg_rg_compressed_bytes: f64,
    avg_rg_uncompressed_bytes: f64,
}

#[derive(Debug)]
struct CpuRow {
    mode: &'static str,
    wall_ms: f64,
    client_cgroup_cpu_ms: Option<f64>,
    client_cgroup_pct: Option<f64>,
    client_proc_cpu_ms: Option<f64>,
    client_proc_pct: Option<f64>,
    rustfs_cgroup_cpu_ms: Option<f64>,
    rustfs_cgroup_pct: Option<f64>,
}

#[derive(Clone, Debug)]
struct HttpRecord {
    method: String,
    path: String,
    range: Option<String>,
    status: u16,
    resp_bytes: u64,
}

#[derive(Debug)]
struct ProxyStats {
    mode: &'static str,
    wall_ms: f64,
    total_requests: usize,
    get_requests: usize,
    head_requests: usize,
    other_requests: usize,
    parquet_get_requests: usize,
    parquet_get_bytes: u64,
    metadata_get_requests: usize,
    metadata_get_bytes: u64,
    total_resp_bytes: u64,
    min_parquet_range_bytes: Option<u64>,
    median_parquet_range_bytes: Option<u64>,
    avg_parquet_range_bytes: Option<f64>,
    max_parquet_range_bytes: Option<u64>,
    sample_ranges: Vec<String>,
}

#[test]
#[ignore = "requires Docker Compose, OpenSSL, and SF1 TPC-H reference answers"]
fn it_scan_perf() -> Result<()> {
    let mut stack = Stack::new()?;
    let proxy_listener =
        StdTcpListener::bind("127.0.0.1:0").context("bind local S3 counting proxy")?;
    proxy_listener
        .set_nonblocking(true)
        .context("set proxy listener nonblocking")?;
    let proxy_addr = proxy_listener.local_addr()?;
    let proxy_url = format!("http://{proxy_addr}");

    // Load all Config variants on the main thread before starting the Tokio runtime.
    let config_d1 = stack.load_config(&[])?;
    let config_d2 = stack.load_config(&[("RDL_NAMESPACE", DEFAULT_RG_NAMESPACE)])?;
    let config_proxy_d1 = stack.load_config(&[("RDL_S3_ENDPOINT", &proxy_url)])?;
    let config_proxy_d2 = stack.load_config(&[
        ("RDL_NAMESPACE", DEFAULT_RG_NAMESPACE),
        ("RDL_S3_ENDPOINT", &proxy_url),
    ])?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let verification: Result<()> = (|| {
        stack.up()?;
        let rustfs_container_id = stack.rustfs_container_id().ok();
        runtime.block_on(run_investigation(
            &stack.repo,
            &stack.directory,
            proxy_listener,
            &config_d1,
            &config_d2,
            &config_proxy_d1,
            &config_proxy_d2,
            rustfs_container_id.as_deref(),
        ))
    })();

    let teardown = stack.down();
    verification?;
    teardown
}

#[test]
#[ignore = "requires Docker Compose, OpenSSL, and SF1 TPC-H reference answers"]
fn it_scan_perf_before_after() -> Result<()> {
    let mut stack = Stack::new()?;
    let proxy_listener =
        StdTcpListener::bind("127.0.0.1:0").context("bind local S3 counting proxy")?;
    proxy_listener
        .set_nonblocking(true)
        .context("set proxy listener nonblocking")?;
    let proxy_addr = proxy_listener.local_addr()?;
    let proxy_url = format!("http://{proxy_addr}");

    let config_after = stack.load_config(&[])?;
    let config_before = stack.load_config(&[("RDL_NAMESPACE", LEGACY_RG_NAMESPACE)])?;
    let config_proxy_after = stack.load_config(&[("RDL_S3_ENDPOINT", &proxy_url)])?;
    let config_proxy_before = stack.load_config(&[
        ("RDL_NAMESPACE", LEGACY_RG_NAMESPACE),
        ("RDL_S3_ENDPOINT", &proxy_url),
    ])?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let verification: Result<()> = (|| {
        stack.up()?;
        let rustfs_container_id = stack.rustfs_container_id().ok();
        runtime.block_on(run_before_after(
            &stack.repo,
            &stack.directory,
            proxy_listener,
            &config_after,
            &config_before,
            &config_proxy_after,
            &config_proxy_before,
            rustfs_container_id.as_deref(),
        ))
    })();

    let teardown = stack.down();
    verification?;
    teardown
}

async fn connect_legacy_iceberg(config: &Config) -> Result<SessionContext> {
    let catalog = rdl_sql::connect_catalog(config).await?;
    let provider = iceberg_datafusion::IcebergCatalogProvider::try_new(Arc::new(catalog)).await?;
    let session_config = SessionConfig::new()
        .with_create_default_catalog_and_schema(false)
        .with_default_catalog_and_schema(&config.warehouse, &config.namespace)
        .with_information_schema(true);
    let ctx = SessionContext::new_with_config(session_config);
    ctx.register_catalog(&config.warehouse, Arc::new(provider));
    Ok(ctx)
}

#[allow(clippy::too_many_arguments)]
async fn run_before_after(
    repo: &Path,
    work_dir: &Path,
    proxy_listener: StdTcpListener,
    config_after: &Config,
    config_before: &Config,
    config_proxy_after: &Config,
    config_proxy_before: &Config,
    rustfs_container_id: Option<&str>,
) -> Result<()> {
    let upstream: SocketAddr = "127.0.0.1:9000".parse()?;
    let proxy = start_http_counting_proxy(proxy_listener, upstream)?;

    rdl_init::step_buckets(config_after)
        .await
        .context("initialize RustFS buckets")?;
    rdl_init::step_bootstrap(config_after)
        .await
        .context("bootstrap Lakekeeper")?;
    rdl_init::step_warehouse(config_after)
        .await
        .context("ensure Lakekeeper warehouse")?;
    rdl_init::step_namespace(config_after)
        .await
        .context("ensure Iceberg namespace")?;

    println!(
        "=== Seeding F1 Dataset (demo, max {} rows/RG, Zstd) ===",
        rdl_loader::DEFAULT_MAX_ROW_GROUP_ROWS
    );
    let reports = rdl_loader::write_tpch(
        config_after,
        Scale::Sf1,
        &config_after.namespace,
        WriteOptions::default(),
    )
    .await
    .context("seed SF1 F1 dataset")?;
    for report in &reports {
        println!(
            "  {}.{}: {:?}, {} rows ({:.2}s)",
            config_after.namespace,
            report.table,
            report.action,
            report.rows,
            report.elapsed.as_secs_f64()
        );
    }

    // Verify F1 table property `rdl.loader.max-row-group-rows` is recorded on lineitem.
    {
        let catalog = rdl_sql::connect_catalog(config_after).await?;
        let ident = TableIdent::new(
            NamespaceIdent::new(config_after.namespace.clone()),
            "lineitem".into(),
        );
        let table = catalog.load_table(&ident).await?;
        let rg_prop = table
            .metadata()
            .properties()
            .get("rdl.loader.max-row-group-rows")
            .map(String::as_str);
        ensure!(
            rg_prop == Some("131072"),
            "expected rdl.loader.max-row-group-rows=131072, got {rg_prop:?}"
        );
    }

    let dataset_after = snapshot_and_download_dataset(
        config_after,
        &config_after.namespace,
        work_dir.join("dataset_after_131k"),
    )
    .await?;

    println!(
        "\n=== Seeding Pre-F1 Dataset ({LEGACY_RG_NAMESPACE}, max {LEGACY_MAX_RG_ROWS} rows/RG, Zstd) ==="
    );
    write_repacked_dataset(
        config_after,
        &dataset_after,
        LEGACY_RG_NAMESPACE,
        Some(LEGACY_MAX_RG_ROWS),
        "rdl-tpch-8k",
    )
    .await?;
    let dataset_before = snapshot_and_download_dataset(
        config_after,
        LEGACY_RG_NAMESPACE,
        work_dir.join("dataset_before_8k"),
    )
    .await?;

    print_parquet_stats("Before (8,192 rows/RG)", &dataset_before.local_dir)?;
    print_parquet_stats("After F1 (131,072 rows/RG)", &dataset_after.local_dir)?;

    let queries_dir = repo.join("bench/queries/tpch");
    let answers_dir = default_answers_dir(repo);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .context("build HTTP client for reference answers")?;
    let mut target_queries: Vec<(&TpchQuery, String, rdl_bench::ResultSet)> = Vec::new();
    for id in TARGET_QUERY_IDS {
        let query = TPCH_QUERIES
            .iter()
            .find(|q| q.id == id)
            .with_context(|| format!("missing TPC-H query Q{id:02}"))?;
        let sql = load_query_sql(&queries_dir, query)?;
        let answer_text = ensure_sf1_answer_with_client(&http, &answers_dir, query).await?;
        let expected = from_tpch_answer(&answer_text, query.columns)?;
        target_queries.push((query, sql, expected));
    }

    let ctx_before = connect_legacy_iceberg(config_before).await?;
    let ctx_f1_only = connect_legacy_iceberg(config_after).await?;
    let ctx_after = rdl_sql::connect(config_after).await?;

    let modes: Vec<(ModeSpec, &SessionContext)> = vec![
        (
            ModeSpec {
                label: "C_before",
                description: "Before fix: 8K RG + IcebergTableScan",
            },
            &ctx_before,
        ),
        (
            ModeSpec {
                label: "C_after_F1",
                description: "After F1 only: 131K RG + IcebergTableScan",
            },
            &ctx_f1_only,
        ),
        (
            ModeSpec {
                label: "C_after_F1+F2",
                description: "After F1+F2: 131K RG + ParallelIcebergScanExec",
            },
            &ctx_after,
        ),
    ];

    let mut all_results = Vec::with_capacity(modes.len());
    for (spec, ctx) in &modes {
        println!(
            "\n--- Running Mode {} ({}) ---",
            spec.label, spec.description
        );
        let mut timings = Vec::with_capacity(target_queries.len());
        for (query, sql, expected) in &target_queries {
            let timing = benchmark_query(ctx, query, sql, expected).await?;
            println!(
                "  {}: {} | cold={:.1}ms | warm_med={:.1}ms (min={:.1}, max={:.1}) | plan={:.1}ms",
                timing.query_label,
                timing.status.label(),
                timing.cold_ms,
                timing.warm_median_ms,
                timing.warm_min_ms,
                timing.warm_max_ms,
                timing.plan_median_ms,
            );
            ensure!(
                timing.status.is_match(),
                "Mode {} {} did not MATCH: {}",
                spec.label,
                timing.query_label,
                timing.status
            );
            timings.push(timing);
        }
        all_results.push(ModeResults {
            spec: *spec,
            timings,
        });
    }

    print_summary_tables(&all_results);

    let q1_sql = &target_queries[0].1;
    let q6_sql = &target_queries[2].1;
    let rustfs_cgroup = rustfs_container_id.and_then(find_container_cgroup_cpu_stat);
    println!(
        "\n=== Q1 CPU Utilization Before/After (warm run; rustfs cgroup: {:?}) ===",
        rustfs_cgroup
    );
    let mut cpu_rows = Vec::with_capacity(modes.len());
    for (spec, ctx) in &modes {
        cpu_rows.push(measure_q1_cpu(spec.label, ctx, q1_sql, rustfs_cgroup.as_deref()).await?);
    }
    print_cpu_table(&cpu_rows);

    println!("\n=== Q6 RustFS HTTP Request Count & Bytes Before/After ===");
    let ctx_before_proxy = connect_legacy_iceberg(config_proxy_before).await?;
    let ctx_f1_proxy = connect_legacy_iceberg(config_proxy_after).await?;
    let ctx_after_proxy = rdl_sql::connect(config_proxy_after).await?;
    let mut proxy_stats = Vec::new();
    for (label, ctx) in [
        ("C_before", &ctx_before_proxy),
        ("C_after_F1", &ctx_f1_proxy),
        ("C_after_F1+F2", &ctx_after_proxy),
    ] {
        let _ = run_sql_collect(ctx, q6_sql).await?;
        proxy.clear();
        let start = Instant::now();
        let _ = run_sql_collect(ctx, q6_sql).await?;
        let wall_ms = start.elapsed().as_secs_f64() * 1_000.0;
        let records = proxy.take();
        proxy_stats.push(summarize_proxy_records(label, wall_ms, &records));
    }
    print_proxy_stats(&proxy_stats);

    for (q_label, sql) in [("Q01", q1_sql), ("Q06", q6_sql)] {
        println!("\n=== EXPLAIN ANALYZE [C_after_F1+F2] {q_label} ===");
        let explain_sql = format!("EXPLAIN ANALYZE {sql}");
        let (batches, _, _) = run_sql_collect(&ctx_after, &explain_sql).await?;
        println!("{}", format_explain_batches(&batches)?);
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_investigation(
    repo: &Path,
    work_dir: &Path,
    proxy_listener: StdTcpListener,
    config_d1: &Config,
    config_d2: &Config,
    config_proxy_d1: &Config,
    config_proxy_d2: &Config,
    rustfs_container_id: Option<&str>,
) -> Result<()> {
    let upstream: SocketAddr = "127.0.0.1:9000".parse()?;
    let proxy = start_http_counting_proxy(proxy_listener, upstream)?;

    // 1. Initialize RustFS buckets, Lakekeeper bootstrap, warehouse, and namespace.
    rdl_init::step_buckets(config_d1)
        .await
        .context("initialize RustFS buckets")?;
    rdl_init::step_bootstrap(config_d1)
        .await
        .context("bootstrap Lakekeeper")?;
    rdl_init::step_warehouse(config_d1)
        .await
        .context("ensure Lakekeeper warehouse")?;
    rdl_init::step_namespace(config_d1)
        .await
        .context("ensure Iceberg namespace")?;

    // 2. Seed Dataset 1 via rdl_loader::write_tpch (T07 layout: max_row_group_row_count = 8,192).
    println!("=== Seeding Dataset 1 (demo, T07 default: max 8,192 rows/RG, Zstd) ===");
    let reports = rdl_loader::write_tpch(
        config_d1,
        Scale::Sf1,
        &config_d1.namespace,
        WriteOptions::default(),
    )
    .await
    .context("seed SF1 Dataset 1")?;
    for report in &reports {
        println!(
            "  {}.{}: {:?}, {} rows ({:.2}s)",
            config_d1.namespace,
            report.table,
            report.action,
            report.rows,
            report.elapsed.as_secs_f64()
        );
    }

    // 3. Collect exact S3 data files for Dataset 1 and download byte-for-byte to local disk.
    let dataset1 =
        snapshot_and_download_dataset(config_d1, &config_d1.namespace, work_dir.join("dataset1"))
            .await?;

    // 4. Write Dataset 2 (demo_default_rg, default Parquet row group size: no max limit, Zstd)
    //    reading exact Arrow RecordBatches from Dataset 1's downloaded Parquet files.
    println!("\n=== Seeding Dataset 2 ({DEFAULT_RG_NAMESPACE}, Parquet default RG size, Zstd) ===");
    write_repacked_dataset(
        config_d1,
        &dataset1,
        DEFAULT_RG_NAMESPACE,
        None,
        "rdl-tpch-def",
    )
    .await?;
    let dataset2 =
        snapshot_and_download_dataset(config_d1, DEFAULT_RG_NAMESPACE, work_dir.join("dataset2"))
            .await?;

    // 5. Inspect Parquet metadata (file count, row group count, avg bytes, footer size).
    print_parquet_stats("Dataset 1 (8,192 rows/RG)", &dataset1.local_dir)?;
    print_parquet_stats(
        "Dataset 2 (Parquet default 1,048,576 rows/RG)",
        &dataset2.local_dir,
    )?;

    // 6. Load target TPC-H queries and verified SF1 reference answers.
    let queries_dir = repo.join("bench/queries/tpch");
    let answers_dir = default_answers_dir(repo);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .context("build HTTP client for reference answers")?;
    let mut target_queries: Vec<(&TpchQuery, String, rdl_bench::ResultSet)> = Vec::new();
    for id in TARGET_QUERY_IDS {
        let query = TPCH_QUERIES
            .iter()
            .find(|q| q.id == id)
            .with_context(|| format!("missing TPC-H query Q{id:02}"))?;
        let sql = load_query_sql(&queries_dir, query)?;
        let answer_text = ensure_sf1_answer_with_client(&http, &answers_dir, query).await?;
        let expected = from_tpch_answer(&answer_text, query.columns)?;
        target_queries.push((query, sql, expected));
    }

    // 7. Build SessionContexts for all measurement modes.
    let default_partitions = SessionConfig::new().target_partitions();
    println!(
        "\n=== Session environment: default target_partitions = {default_partitions}, default batch_size = {} ===",
        SessionConfig::new().batch_size()
    );

    let ctx_a = build_local_context(&dataset1.local_dir, None).await?;
    let ctx_b = build_s3_listing_context(config_d1, &dataset1.s3_paths, None).await?;
    let ctx_b_1p = build_s3_listing_context(config_d1, &dataset1.s3_paths, Some(1)).await?;
    let ctx_c = rdl_sql::connect(config_d1).await?;

    let ctx_a_prime = build_local_context(&dataset2.local_dir, None).await?;
    let ctx_b_prime = build_s3_listing_context(config_d1, &dataset2.s3_paths, None).await?;
    let ctx_b_prime_1p = build_s3_listing_context(config_d1, &dataset2.s3_paths, Some(1)).await?;
    let ctx_c_prime = rdl_sql::connect(config_d2).await?;

    let modes: Vec<(ModeSpec, &SessionContext)> = vec![
        (
            ModeSpec {
                label: "A",
                description: "Local Parquet (8K RG, 4p)",
            },
            &ctx_a,
        ),
        (
            ModeSpec {
                label: "B",
                description: "ListingTable S3 RustFS (8K RG, 4p)",
            },
            &ctx_b,
        ),
        (
            ModeSpec {
                label: "B_1p",
                description: "ListingTable S3 RustFS (8K RG, 1p)",
            },
            &ctx_b_1p,
        ),
        (
            ModeSpec {
                label: "C",
                description: "rdl_sql Iceberg RustFS (8K RG)",
            },
            &ctx_c,
        ),
        (
            ModeSpec {
                label: "A'",
                description: "Local Parquet (default RG, 4p)",
            },
            &ctx_a_prime,
        ),
        (
            ModeSpec {
                label: "B'",
                description: "ListingTable S3 RustFS (default RG, 4p)",
            },
            &ctx_b_prime,
        ),
        (
            ModeSpec {
                label: "B'_1p",
                description: "ListingTable S3 RustFS (default RG, 1p)",
            },
            &ctx_b_prime_1p,
        ),
        (
            ModeSpec {
                label: "C'",
                description: "rdl_sql Iceberg RustFS (default RG)",
            },
            &ctx_c_prime,
        ),
    ];

    // 8. Run 1 cold + 3 warm per mode × query, verify MATCH, and print tables.
    let mut all_results = Vec::with_capacity(modes.len());
    for (spec, ctx) in &modes {
        println!(
            "\n--- Running Mode {} ({}) ---",
            spec.label, spec.description
        );
        let mut timings = Vec::with_capacity(target_queries.len());
        for (query, sql, expected) in &target_queries {
            let timing = benchmark_query(ctx, query, sql, expected).await?;
            println!(
                "  {}: {} | cold={:.1}ms | warm_med={:.1}ms (min={:.1}, max={:.1}) | plan={:.1}ms",
                timing.query_label,
                timing.status.label(),
                timing.cold_ms,
                timing.warm_median_ms,
                timing.warm_min_ms,
                timing.warm_max_ms,
                timing.plan_median_ms,
            );
            ensure!(
                timing.status.is_match(),
                "Mode {} {} did not MATCH: {}",
                spec.label,
                timing.query_label,
                timing.status
            );
            timings.push(timing);
        }
        all_results.push(ModeResults {
            spec: *spec,
            timings,
        });
    }

    print_summary_tables(&all_results);

    // 9. Measure CPU utilization during Q1 across all modes (1 warm run each).
    let q1_sql = &target_queries[0].1;
    let q6_sql = &target_queries[2].1;
    let rustfs_cgroup = rustfs_container_id.and_then(find_container_cgroup_cpu_stat);
    println!(
        "\n=== Q1 CPU Utilization (warm run; rustfs cgroup: {:?}) ===",
        rustfs_cgroup
    );
    let mut cpu_rows = Vec::with_capacity(modes.len());
    for (spec, ctx) in &modes {
        let row = measure_q1_cpu(spec.label, ctx, q1_sql, rustfs_cgroup.as_deref()).await?;
        cpu_rows.push(row);
    }
    print_cpu_table(&cpu_rows);

    // 10. Measure Q6 HTTP request counts and bytes to RustFS via local counting proxy.
    println!("\n=== Q6 RustFS HTTP Request Count & Bytes (via local counting proxy) ===");
    let ctx_b_proxy = build_s3_listing_context(config_proxy_d1, &dataset1.s3_paths, None).await?;
    let ctx_b_prime_proxy =
        build_s3_listing_context(config_proxy_d1, &dataset2.s3_paths, None).await?;
    let ctx_c_proxy = rdl_sql::connect(config_proxy_d1).await?;
    let ctx_c_prime_proxy = rdl_sql::connect(config_proxy_d2).await?;

    let proxy_modes: [(&str, &SessionContext); 4] = [
        ("B", &ctx_b_proxy),
        ("C", &ctx_c_proxy),
        ("B'", &ctx_b_prime_proxy),
        ("C'", &ctx_c_prime_proxy),
    ];
    let mut proxy_stats = Vec::with_capacity(proxy_modes.len());
    for (label, ctx) in proxy_modes {
        // Warm up once before measuring, then clear proxy log and run one Q6.
        let _ = run_sql_collect(ctx, q6_sql).await?;
        proxy.clear();
        let start = Instant::now();
        let _ = run_sql_collect(ctx, q6_sql).await?;
        let wall_ms = start.elapsed().as_secs_f64() * 1_000.0;
        let records = proxy.take();
        proxy_stats.push(summarize_proxy_records(label, wall_ms, &records));
    }
    print_proxy_stats(&proxy_stats);

    // 11. Micro-probe: raw iceberg::Table::scan() on lineitem (Q6 columns) to isolate
    //     batch_size (1024 vs 8192), RowFilter predicate overhead, and row_selection.
    println!("\n=== Raw iceberg::Table::scan() Q6 Micro-Probe (lineitem) ===");
    run_iceberg_raw_scan_probe(config_d1, &config_d1.namespace, "Dataset 1 (8K RG)").await?;
    run_iceberg_raw_scan_probe(config_d1, DEFAULT_RG_NAMESPACE, "Dataset 2 (default RG)").await?;

    // 12. Capture EXPLAIN ANALYZE full text for Q1 and Q6 under Mode C (and B, A, C' for comparison).
    for (mode_label, ctx) in [
        ("C", &ctx_c),
        ("B", &ctx_b),
        ("A", &ctx_a),
        ("C'", &ctx_c_prime),
    ] {
        for (q_label, sql) in [("Q01", q1_sql), ("Q06", q6_sql)] {
            println!("\n=== EXPLAIN ANALYZE [{mode_label}] {q_label} ===");
            let explain_sql = format!("EXPLAIN ANALYZE {sql}");
            let (batches, _, _) = run_sql_collect(ctx, &explain_sql).await?;
            let formatted = format_explain_batches(&batches)?;
            println!("{formatted}");
        }
    }

    Ok(())
}

async fn snapshot_and_download_dataset(
    config: &Config,
    namespace: &str,
    local_dir: PathBuf,
) -> Result<TableDataset> {
    fs::create_dir_all(&local_dir)?;
    let catalog = rdl_sql::connect_catalog(config).await?;
    let ns = NamespaceIdent::new(namespace.to_owned());
    let s3 = config.s3();
    let mut s3_paths = HashMap::new();

    for table_name in TABLES {
        let ident = TableIdent::new(ns.clone(), table_name.to_owned());
        let table = catalog
            .load_table(&ident)
            .await
            .with_context(|| format!("load Iceberg table {namespace}.{table_name}"))?;
        let tasks: Vec<_> = table
            .scan()
            .build()?
            .plan_files()
            .await?
            .try_collect()
            .await?;
        let mut paths = Vec::with_capacity(tasks.len());
        let table_local_dir = local_dir.join(table_name);
        fs::create_dir_all(&table_local_dir)?;

        for task in tasks {
            let s3_uri = task.data_file_path().to_owned();
            let parsed =
                Url::parse(&s3_uri).with_context(|| format!("parse Iceberg file URI {s3_uri}"))?;
            let bucket = parsed
                .host_str()
                .with_context(|| format!("missing bucket in {s3_uri}"))?;
            let key = parsed.path().trim_start_matches('/');
            let file_name = Path::new(key)
                .file_name()
                .with_context(|| format!("missing filename in {s3_uri}"))?;
            let dest = table_local_dir.join(file_name);

            let resp = s3
                .get_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .with_context(|| format!("download s3://{bucket}/{key}"))?;
            let body = resp.body.collect().await?.into_bytes();
            fs::write(&dest, &body)?;
            paths.push(s3_uri);
        }
        paths.sort();
        s3_paths.insert(table_name.to_owned(), paths);
    }

    Ok(TableDataset {
        s3_paths,
        local_dir,
    })
}

async fn write_repacked_dataset(
    config: &Config,
    source: &TableDataset,
    target_namespace: &str,
    max_row_group_rows: Option<usize>,
    file_prefix: &str,
) -> Result<()> {
    let catalog = rdl_sql::connect_catalog(config).await?;
    let ns = NamespaceIdent::new(target_namespace.to_owned());
    if !catalog.namespace_exists(&ns).await? {
        catalog.create_namespace(&ns, HashMap::new()).await?;
    }

    let mut props_builder =
        WriterProperties::builder().set_compression(ParquetCompression::ZSTD(ZstdLevel::default()));
    if let Some(max_rows) = max_row_group_rows {
        props_builder = props_builder.set_max_row_group_row_count(Some(max_rows));
    }
    let writer_props = props_builder.build();
    let read_batch_size = max_row_group_rows.unwrap_or(65_536);

    for table_name in TABLES {
        let start = Instant::now();
        let table_dir = source.local_dir.join(table_name);
        let mut files: Vec<PathBuf> = fs::read_dir(&table_dir)?
            .filter_map(|entry| entry.ok().map(|e| e.path()))
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("parquet"))
            .collect();
        files.sort();
        ensure!(!files.is_empty(), "no parquet files for {table_name}");

        let first_reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&files[0])?)?;
        let arrow_schema = first_reader.schema().clone();
        let iceberg_schema = IcebergSchema::try_from(arrow_schema.as_ref())?;

        let creation = TableCreation::builder()
            .name(table_name.to_owned())
            .schema(iceberg_schema)
            .build();
        let table = catalog.create_table(&ns, creation).await?;

        let parquet_writer = ParquetWriterBuilder::new(
            writer_props.clone(),
            table.metadata().current_schema().clone(),
        );
        let rolling = RollingFileWriterBuilder::new(
            parquet_writer,
            DEFAULT_TARGET_FILE_SIZE,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata())?,
            DefaultFileNameGenerator::new(file_prefix.into(), None, DataFileFormat::Parquet),
        );
        let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
        let mut total_rows: u64 = 0;

        for file_path in &files {
            let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(file_path)?)?
                .with_batch_size(read_batch_size)
                .build()?;
            for batch in reader {
                let batch = batch?;
                total_rows += batch.num_rows() as u64;
                writer.write(batch).await?;
            }
        }
        let data_files = writer.close().await?;
        let tx = Transaction::new(&table);
        tx.fast_append()
            .add_data_files(data_files)
            .apply(tx)?
            .commit(&catalog)
            .await?;

        println!(
            "  {target_namespace}.{table_name}: {total_rows} rows ({:.2}s)",
            start.elapsed().as_secs_f64()
        );
    }

    Ok(())
}

fn inspect_table_parquet_files(table_dir: &Path) -> Result<Vec<ParquetFileStats>> {
    let mut paths: Vec<PathBuf> = fs::read_dir(table_dir)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("parquet"))
        .collect();
    paths.sort();

    let mut stats = Vec::with_capacity(paths.len());
    for path in paths {
        let mut file = File::open(&path)?;
        let file_bytes = file.metadata()?.len();
        ensure!(
            file_bytes >= 12,
            "parquet file too small: {}",
            path.display()
        );
        file.seek(SeekFrom::End(-8))?;
        let mut footer_len_buf = [0u8; 4];
        file.read_exact(&mut footer_len_buf)?;
        let footer_bytes = u32::from_le_bytes(footer_len_buf);

        let reader = SerializedFileReader::new(File::open(&path)?)?;
        let meta = reader.metadata();
        let rgs = meta.row_groups();
        let row_groups = rgs.len();
        let total_rows: i64 = rgs.iter().map(|rg| rg.num_rows()).sum();
        let min_rg_rows = rgs.iter().map(|rg| rg.num_rows()).min().unwrap_or(0);
        let max_rg_rows = rgs.iter().map(|rg| rg.num_rows()).max().unwrap_or(0);
        let avg_rg_rows = if row_groups > 0 {
            total_rows as f64 / row_groups as f64
        } else {
            0.0
        };

        let compressed_per_rg: Vec<i64> = rgs.iter().map(|rg| rg.compressed_size()).collect();
        let uncompressed_per_rg: Vec<i64> = rgs.iter().map(|rg| rg.total_byte_size()).collect();
        let min_rg_compressed_bytes = compressed_per_rg.iter().copied().min().unwrap_or(0);
        let max_rg_compressed_bytes = compressed_per_rg.iter().copied().max().unwrap_or(0);
        let avg_rg_compressed_bytes = if row_groups > 0 {
            compressed_per_rg.iter().sum::<i64>() as f64 / row_groups as f64
        } else {
            0.0
        };
        let avg_rg_uncompressed_bytes = if row_groups > 0 {
            uncompressed_per_rg.iter().sum::<i64>() as f64 / row_groups as f64
        } else {
            0.0
        };

        stats.push(ParquetFileStats {
            file_name: path
                .file_name()
                .map_or_else(String::new, |s| s.to_string_lossy().into_owned()),
            file_bytes,
            footer_bytes,
            row_groups,
            total_rows,
            min_rg_rows,
            max_rg_rows,
            avg_rg_rows,
            min_rg_compressed_bytes,
            max_rg_compressed_bytes,
            avg_rg_compressed_bytes,
            avg_rg_uncompressed_bytes,
        });
    }
    Ok(stats)
}

fn print_parquet_stats(title: &str, dataset_dir: &Path) -> Result<()> {
    println!("\n=== Parquet File & Row Group Metadata: {title} ===");
    println!(
        "| Table | Files | Total Size (MiB) | Total RGs | Avg Rows/RG | Avg RG Comp (KiB) | Avg RG Uncomp (KiB) | Footer (KiB) |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for table in TABLES {
        let stats = inspect_table_parquet_files(&dataset_dir.join(table))?;
        let file_count = stats.len();
        let total_bytes: u64 = stats.iter().map(|s| s.file_bytes).sum();
        let total_rgs: usize = stats.iter().map(|s| s.row_groups).sum();
        let total_rows: i64 = stats.iter().map(|s| s.total_rows).sum();
        let total_footer: u64 = stats.iter().map(|s| u64::from(s.footer_bytes)).sum();
        let total_rg_comp: f64 = stats
            .iter()
            .map(|s| s.avg_rg_compressed_bytes * s.row_groups as f64)
            .sum();
        let total_rg_uncomp: f64 = stats
            .iter()
            .map(|s| s.avg_rg_uncompressed_bytes * s.row_groups as f64)
            .sum();
        let avg_rows = if total_rgs > 0 {
            total_rows as f64 / total_rgs as f64
        } else {
            0.0
        };
        let avg_comp_kib = if total_rgs > 0 {
            (total_rg_comp / total_rgs as f64) / 1024.0
        } else {
            0.0
        };
        let avg_uncomp_kib = if total_rgs > 0 {
            (total_rg_uncomp / total_rgs as f64) / 1024.0
        } else {
            0.0
        };
        println!(
            "| {table} | {file_count} | {:.2} | {total_rgs} | {:.1} | {:.1} | {:.1} | {:.1} |",
            total_bytes as f64 / (1024.0 * 1024.0),
            avg_rows,
            avg_comp_kib,
            avg_uncomp_kib,
            total_footer as f64 / 1024.0,
        );
    }

    let lineitem_stats = inspect_table_parquet_files(&dataset_dir.join("lineitem"))?;
    println!("\nLineitem per-file details ({title}):");
    for s in &lineitem_stats {
        println!(
            "  {}: size={} B ({:.2} MiB), footer={} B ({:.1} KiB), row_groups={}, rows={} (min={}, avg={:.1}, max={}), rg_compressed_bytes=(min={}, avg={:.0}, max={}), rg_uncompressed_avg={:.0} B",
            s.file_name,
            s.file_bytes,
            s.file_bytes as f64 / (1024.0 * 1024.0),
            s.footer_bytes,
            f64::from(s.footer_bytes) / 1024.0,
            s.row_groups,
            s.total_rows,
            s.min_rg_rows,
            s.avg_rg_rows,
            s.max_rg_rows,
            s.min_rg_compressed_bytes,
            s.avg_rg_compressed_bytes,
            s.max_rg_compressed_bytes,
            s.avg_rg_uncompressed_bytes,
        );
    }
    Ok(())
}

async fn build_local_context(
    dataset_dir: &Path,
    target_partitions: Option<usize>,
) -> Result<SessionContext> {
    let mut cfg = SessionConfig::new();
    if let Some(p) = target_partitions {
        cfg = cfg.with_target_partitions(p);
    }
    let ctx = SessionContext::new_with_config(cfg);
    let parquet_opts = ctx.copied_table_options().parquet;

    for table_name in TABLES {
        let table_dir = dataset_dir.join(table_name);
        let mut files: Vec<PathBuf> = fs::read_dir(&table_dir)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("parquet"))
            .collect();
        files.sort();
        let mut urls = Vec::with_capacity(files.len());
        for path in files {
            let url = Url::from_file_path(&path).map_err(|()| {
                anyhow::anyhow!("cannot convert path to file URL: {}", path.display())
            })?;
            urls.push(ListingTableUrl::parse(url.as_str())?);
        }
        let listing_options = ListingOptions::new(Arc::new(
            ParquetFormat::default().with_options(parquet_opts.clone()),
        ))
        .with_file_extension(".parquet")
        .with_collect_stat(true);
        let table_config = ListingTableConfig::new_with_multi_paths(urls)
            .with_listing_options(listing_options)
            .infer_schema(&ctx.state())
            .await?;
        let table = ListingTable::try_new(table_config)?;
        ctx.register_table(table_name, Arc::new(table))?;
    }
    Ok(ctx)
}

async fn build_s3_listing_context(
    config: &Config,
    s3_paths: &HashMap<String, Vec<String>>,
    target_partitions: Option<usize>,
) -> Result<SessionContext> {
    let mut cfg = SessionConfig::new();
    if let Some(p) = target_partitions {
        cfg = cfg.with_target_partitions(p);
    }
    let ctx = SessionContext::new_with_config(cfg);
    let (access, secret) = config.s3_credentials();
    let s3 = AmazonS3Builder::new()
        .with_endpoint(config.s3_endpoint.as_str())
        .with_region(rdl_common::S3_REGION)
        .with_bucket_name(&config.warehouse)
        .with_access_key_id(access)
        .with_secret_access_key(secret)
        .with_virtual_hosted_style_request(false)
        .with_allow_http(true)
        .build()
        .context("build object_store AmazonS3 client")?;
    let store_url = Url::parse(&format!("s3://{}/", config.warehouse))?;
    ctx.register_object_store(&store_url, Arc::new(s3));

    let parquet_opts = ctx.copied_table_options().parquet;
    for table_name in TABLES {
        let paths = s3_paths
            .get(table_name)
            .with_context(|| format!("missing s3 paths for {table_name}"))?;
        let mut urls = Vec::with_capacity(paths.len());
        for path in paths {
            urls.push(ListingTableUrl::parse(path)?);
        }
        let listing_options = ListingOptions::new(Arc::new(
            ParquetFormat::default().with_options(parquet_opts.clone()),
        ))
        .with_file_extension(".parquet")
        .with_collect_stat(true);
        let table_config = ListingTableConfig::new_with_multi_paths(urls)
            .with_listing_options(listing_options)
            .infer_schema(&ctx.state())
            .await?;
        let table = ListingTable::try_new(table_config)?;
        ctx.register_table(table_name, Arc::new(table))?;
    }
    Ok(ctx)
}

async fn run_sql_collect(
    ctx: &SessionContext,
    sql: &str,
) -> Result<(Vec<rdl_sql::arrow::record_batch::RecordBatch>, f64, f64)> {
    let planning = Instant::now();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let plan_ms = planning.elapsed().as_secs_f64() * 1_000.0;

    let execution = Instant::now();
    let schema = plan.schema();
    let mut batches = collect(plan, ctx.task_ctx()).await?;
    let exec_ms = execution.elapsed().as_secs_f64() * 1_000.0;
    if batches.is_empty() {
        batches.push(rdl_sql::arrow::record_batch::RecordBatch::new_empty(schema));
    }
    Ok((batches, plan_ms, exec_ms))
}

async fn benchmark_query(
    ctx: &SessionContext,
    query: &TpchQuery,
    sql: &str,
    expected: &rdl_bench::ResultSet,
) -> Result<QueryTiming> {
    let query_label = format!("Q{:02}", query.id);

    // 1 cold run
    let (cold_batches, _, cold_ms) = tokio::time::timeout(QUERY_TIMEOUT, run_sql_collect(ctx, sql))
        .await
        .with_context(|| format!("{query_label} cold run timed out"))??;
    let status = match from_arrow_batches(&cold_batches) {
        Ok(actual) => compare_results(expected, &actual, query.order),
        Err(error) => QueryStatus::Fail {
            error: error.to_string(),
        },
    };

    // 3 warm runs
    let mut warm_runs_ms = Vec::with_capacity(WARM_RUNS);
    let mut plan_runs_ms = Vec::with_capacity(WARM_RUNS);
    for _ in 0..WARM_RUNS {
        let (_, plan_ms, exec_ms) = tokio::time::timeout(QUERY_TIMEOUT, run_sql_collect(ctx, sql))
            .await
            .with_context(|| format!("{query_label} warm run timed out"))??;
        warm_runs_ms.push(exec_ms);
        plan_runs_ms.push(plan_ms);
    }

    let warm_median_ms = median(&warm_runs_ms);
    let warm_min_ms = warm_runs_ms.iter().copied().fold(f64::INFINITY, f64::min);
    let warm_max_ms = warm_runs_ms
        .iter()
        .copied()
        .fold(f64::NEG_INFINITY, f64::max);
    let plan_median_ms = median(&plan_runs_ms);

    Ok(QueryTiming {
        query_label,
        cold_ms,
        warm_runs_ms,
        warm_median_ms,
        warm_min_ms,
        warm_max_ms,
        plan_median_ms,
        status,
    })
}

fn median(values: &[f64]) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let n = sorted.len();
    if n == 0 {
        0.0
    } else if n % 2 == 1 {
        sorted[n / 2]
    } else {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
    }
}

fn print_summary_tables(results: &[ModeResults]) {
    println!("\n=== Warm Execution Time Median (ms) ===");
    print!("| Query |");
    for m in results {
        print!(" {} |", m.spec.label);
    }
    println!();
    print!("| --- |");
    for _ in results {
        print!(" ---: |");
    }
    println!();

    let query_count = results.first().map_or(0, |r| r.timings.len());
    for qi in 0..query_count {
        let q_label = &results[0].timings[qi].query_label;
        print!("| {q_label} |");
        for m in results {
            print!(" {:.1} |", m.timings[qi].warm_median_ms);
        }
        println!();
    }

    println!("\n=== Detailed Cold / Warm Runs (ms) ===");
    println!(
        "| Mode | Query | Cold (ms) | Warm Runs (ms) | Warm Median (ms) | Plan Median (ms) | Status |"
    );
    println!("| --- | --- | ---: | --- | ---: | ---: | --- |");
    for m in results {
        for t in &m.timings {
            let runs = t
                .warm_runs_ms
                .iter()
                .map(|v| format!("{v:.1}"))
                .collect::<Vec<_>>()
                .join(", ");
            println!(
                "| {} | {} | {:.1} | [{}] | {:.1} | {:.1} | {} |",
                m.spec.label,
                t.query_label,
                t.cold_ms,
                runs,
                t.warm_median_ms,
                t.plan_median_ms,
                t.status.label(),
            );
        }
    }
}

async fn run_iceberg_raw_scan_probe(config: &Config, namespace: &str, label: &str) -> Result<()> {
    let catalog = rdl_sql::connect_catalog(config).await?;
    let ident = TableIdent::new(NamespaceIdent::new(namespace.to_owned()), "lineitem".into());
    let table = catalog.load_table(&ident).await?;
    let cols = ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"];

    // Q6 predicate: l_shipdate >= 1994-01-01 AND l_shipdate < 1995-01-01
    // AND l_discount >= 0.05 AND l_discount <= 0.07 AND l_quantity < 24.00
    // 1994-01-01 = 8766 days since 1970-01-01; 1995-01-01 = 9131 days.
    let q6_pred = Reference::new("l_shipdate")
        .greater_than_or_equal_to(Datum::date(8766))
        .and(Reference::new("l_shipdate").less_than(Datum::date(9131)))
        .and(
            Reference::new("l_discount").greater_than_or_equal_to(Datum::decimal_from_str("0.05")?),
        )
        .and(Reference::new("l_discount").less_than_or_equal_to(Datum::decimal_from_str("0.07")?))
        .and(Reference::new("l_quantity").less_than(Datum::decimal_from_str("24.00")?));

    let configs: [(&str, Option<usize>, bool, bool); 5] = [
        ("batch=default(1024), no_pred", None, false, false),
        ("batch=8192, no_pred", Some(8192), false, false),
        (
            "batch=default(1024), q6_pred (RowFilter)",
            None,
            true,
            false,
        ),
        ("batch=8192, q6_pred (RowFilter)", Some(8192), true, false),
        (
            "batch=8192, q6_pred + row_selection",
            Some(8192),
            true,
            true,
        ),
    ];

    println!("  [{label}]");
    println!("  | Variant | Warm Median (ms) | Rows | Batches |");
    println!("  | --- | ---: | ---: | ---: |");
    for (variant, batch_size, use_pred, row_sel) in configs {
        let mut times = Vec::new();
        let mut last_rows = 0usize;
        let mut last_batches = 0usize;
        // 1 cold + 3 warm
        for run in 0..=WARM_RUNS {
            let start = Instant::now();
            let mut builder = table
                .scan()
                .select(cols)
                .with_row_selection_enabled(row_sel);
            if let Some(bs) = batch_size {
                builder = builder.with_batch_size(Some(bs));
            }
            if use_pred {
                builder = builder.with_filter(q6_pred.clone());
            }
            let scan = builder.build()?;
            let mut stream = scan.to_arrow().await?;
            let mut rows = 0usize;
            let mut batches = 0usize;
            while let Some(batch) = stream.try_next().await? {
                rows += batch.num_rows();
                batches += 1;
            }
            let elapsed_ms = start.elapsed().as_secs_f64() * 1_000.0;
            if run > 0 {
                times.push(elapsed_ms);
            }
            last_rows = rows;
            last_batches = batches;
        }
        println!(
            "  | {variant} | {:.1} | {last_rows} | {last_batches} |",
            median(&times)
        );
    }
    Ok(())
}

fn format_explain_batches(batches: &[rdl_sql::arrow::record_batch::RecordBatch]) -> Result<String> {
    let mut out = String::new();
    for batch in batches {
        if batch.num_columns() >= 2 {
            let plan_types = rdl_sql::arrow::util::display::ArrayFormatter::try_new(
                batch.column(0).as_ref(),
                &Default::default(),
            )?;
            let plans = rdl_sql::arrow::util::display::ArrayFormatter::try_new(
                batch.column(1).as_ref(),
                &Default::default(),
            )?;
            for row in 0..batch.num_rows() {
                out.push_str(&format!(
                    "[{}]\n{}\n",
                    plan_types.value(row),
                    plans.value(row)
                ));
            }
        }
    }
    Ok(out)
}

async fn measure_q1_cpu(
    mode: &'static str,
    ctx: &SessionContext,
    q1_sql: &str,
    rustfs_cgroup_cpu_stat: Option<&Path>,
) -> Result<CpuRow> {
    let client_cgroup = self_cgroup_cpu_stat();
    let cgroup_before = client_cgroup
        .as_deref()
        .and_then(read_cgroup_cpu_usage_usec);
    let proc_before = read_proc_self_cpu_usec();
    let rustfs_before = rustfs_cgroup_cpu_stat.and_then(read_cgroup_cpu_usage_usec);

    let start = Instant::now();
    let _ = run_sql_collect(ctx, q1_sql).await?;
    let wall_us = start.elapsed().as_secs_f64() * 1_000_000.0;

    let cgroup_after = client_cgroup
        .as_deref()
        .and_then(read_cgroup_cpu_usage_usec);
    let proc_after = read_proc_self_cpu_usec();
    let rustfs_after = rustfs_cgroup_cpu_stat.and_then(read_cgroup_cpu_usage_usec);

    let diff_ms_and_pct = |before: Option<u64>, after: Option<u64>| -> (Option<f64>, Option<f64>) {
        match (before, after) {
            (Some(b), Some(a)) if a >= b && wall_us > 0.0 => {
                let d_us = (a - b) as f64;
                (Some(d_us / 1_000.0), Some((d_us / wall_us) * 100.0))
            }
            _ => (None, None),
        }
    };

    let (client_cgroup_cpu_ms, client_cgroup_pct) = diff_ms_and_pct(cgroup_before, cgroup_after);
    let (client_proc_cpu_ms, client_proc_pct) = diff_ms_and_pct(proc_before, proc_after);
    let (rustfs_cgroup_cpu_ms, rustfs_cgroup_pct) = diff_ms_and_pct(rustfs_before, rustfs_after);

    Ok(CpuRow {
        mode,
        wall_ms: wall_us / 1_000.0,
        client_cgroup_cpu_ms,
        client_cgroup_pct,
        client_proc_cpu_ms,
        client_proc_pct,
        rustfs_cgroup_cpu_ms,
        rustfs_cgroup_pct,
    })
}

fn print_cpu_table(rows: &[CpuRow]) {
    println!(
        "| Mode | Q1 Wall (ms) | Client cgroup CPU (ms) | Client cgroup CPU (%) | Client /proc CPU (ms) | Client /proc CPU (%) | RustFS cgroup CPU (ms) | RustFS cgroup CPU (%) |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    let fmt_opt = |v: Option<f64>| v.map_or_else(|| "-".to_owned(), |x| format!("{x:.1}"));
    for r in rows {
        println!(
            "| {} | {:.1} | {} | {} | {} | {} | {} | {} |",
            r.mode,
            r.wall_ms,
            fmt_opt(r.client_cgroup_cpu_ms),
            fmt_opt(r.client_cgroup_pct),
            fmt_opt(r.client_proc_cpu_ms),
            fmt_opt(r.client_proc_pct),
            fmt_opt(r.rustfs_cgroup_cpu_ms),
            fmt_opt(r.rustfs_cgroup_pct),
        );
    }
}

fn self_cgroup_cpu_stat() -> Option<PathBuf> {
    let content = fs::read_to_string("/proc/self/cgroup").ok()?;
    for line in content.lines() {
        if let Some(rel) = line.strip_prefix("0::") {
            let path = PathBuf::from(format!("/sys/fs/cgroup{rel}/cpu.stat"));
            if path.exists() {
                return Some(path);
            }
        }
    }
    None
}

fn find_container_cgroup_cpu_stat(container_id: &str) -> Option<PathBuf> {
    let candidates = [
        PathBuf::from(format!(
            "/sys/fs/cgroup/system.slice/docker-{container_id}.scope/cpu.stat"
        )),
        PathBuf::from(format!("/sys/fs/cgroup/docker/{container_id}/cpu.stat")),
    ];
    candidates.into_iter().find(|p| p.exists())
}

fn read_cgroup_cpu_usage_usec(path: &Path) -> Option<u64> {
    let content = fs::read_to_string(path).ok()?;
    for line in content.lines() {
        if let Some(val) = line.strip_prefix("usage_usec ") {
            return val.trim().parse::<u64>().ok();
        }
    }
    None
}

fn read_proc_self_cpu_usec() -> Option<u64> {
    let content = fs::read_to_string("/proc/self/stat").ok()?;
    let after_comm = content.rsplit_once(") ")?.1;
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    // Fields after ')': 0=state(3), ..., 11=utime(14), 12=stime(15).
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    // Standard Linux USER_HZ is 100 (10,000 us per tick).
    Some((utime + stime) * 10_000)
}

struct HttpCountingProxy {
    records: Arc<Mutex<Vec<HttpRecord>>>,
}

impl HttpCountingProxy {
    fn clear(&self) {
        if let Ok(mut guard) = self.records.lock() {
            guard.clear();
        }
    }

    fn take(&self) -> Vec<HttpRecord> {
        self.records
            .lock()
            .map_or_else(|_| Vec::new(), |mut guard| std::mem::take(&mut *guard))
    }
}

fn start_http_counting_proxy(
    std_listener: StdTcpListener,
    upstream: SocketAddr,
) -> Result<HttpCountingProxy> {
    let listener = TcpListener::from_std(std_listener)?;
    let records = Arc::new(Mutex::new(Vec::<HttpRecord>::new()));
    let records_bg = records.clone();

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let records_conn = records_bg.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let service = service_fn(move |req: Request<Incoming>| {
                    let records_req = records_conn.clone();
                    async move { forward_http_request(req, upstream, records_req).await }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .preserve_header_case(true)
                    .serve_connection(io, service)
                    .await;
            });
        }
    });

    Ok(HttpCountingProxy { records })
}

async fn forward_http_request(
    req: Request<Incoming>,
    upstream: SocketAddr,
    records: Arc<Mutex<Vec<HttpRecord>>>,
) -> std::result::Result<Response<Full<Bytes>>, hyper::Error> {
    let method = req.method().as_str().to_owned();
    let path = req.uri().path().to_owned();
    let range = req
        .headers()
        .get("range")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    let (parts, body) = req.into_parts();
    let req_bytes = body.collect().await?.to_bytes();
    let out_req = Request::from_parts(parts, Full::new(req_bytes));

    let Ok(upstream_stream) = TcpStream::connect(upstream).await else {
        return Ok(Response::builder()
            .status(502)
            .body(Full::new(Bytes::from_static(b"bad gateway")))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))));
    };
    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(TokioIo::new(upstream_stream)).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let resp = sender.send_request(out_req).await?;
    let status = resp.status().as_u16();
    let (resp_parts, resp_body) = resp.into_parts();
    let resp_bytes = resp_body.collect().await?.to_bytes();
    let byte_len = resp_bytes.len() as u64;

    if let Ok(mut guard) = records.lock() {
        guard.push(HttpRecord {
            method,
            path,
            range,
            status,
            resp_bytes: byte_len,
        });
    }

    Ok(Response::from_parts(resp_parts, Full::new(resp_bytes)))
}

fn summarize_proxy_records(mode: &'static str, wall_ms: f64, records: &[HttpRecord]) -> ProxyStats {
    let total_requests = records.len();
    let get_requests = records.iter().filter(|r| r.method == "GET").count();
    let head_requests = records.iter().filter(|r| r.method == "HEAD").count();
    let other_requests = total_requests - get_requests - head_requests;

    let parquet_gets: Vec<&HttpRecord> = records
        .iter()
        .filter(|r| r.method == "GET" && r.path.ends_with(".parquet"))
        .collect();
    let metadata_gets: Vec<&HttpRecord> = records
        .iter()
        .filter(|r| r.method == "GET" && !r.path.ends_with(".parquet"))
        .collect();

    let parquet_get_requests = parquet_gets.len();
    let parquet_get_bytes: u64 = parquet_gets.iter().map(|r| r.resp_bytes).sum();
    let metadata_get_requests = metadata_gets.len();
    let metadata_get_bytes: u64 = metadata_gets.iter().map(|r| r.resp_bytes).sum();
    let total_resp_bytes: u64 = records.iter().map(|r| r.resp_bytes).sum();

    let mut range_sizes: Vec<u64> = parquet_gets.iter().map(|r| r.resp_bytes).collect();
    range_sizes.sort_unstable();
    let min_parquet_range_bytes = range_sizes.first().copied();
    let max_parquet_range_bytes = range_sizes.last().copied();
    let median_parquet_range_bytes = if range_sizes.is_empty() {
        None
    } else {
        Some(range_sizes[range_sizes.len() / 2])
    };
    let avg_parquet_range_bytes = if range_sizes.is_empty() {
        None
    } else {
        Some(parquet_get_bytes as f64 / range_sizes.len() as f64)
    };

    let sample_ranges = parquet_gets
        .iter()
        .take(5)
        .map(|r| {
            format!(
                "{} ({} B, HTTP {})",
                r.range.as_deref().unwrap_or("full"),
                r.resp_bytes,
                r.status
            )
        })
        .collect();

    ProxyStats {
        mode,
        wall_ms,
        total_requests,
        get_requests,
        head_requests,
        other_requests,
        parquet_get_requests,
        parquet_get_bytes,
        metadata_get_requests,
        metadata_get_bytes,
        total_resp_bytes,
        min_parquet_range_bytes,
        median_parquet_range_bytes,
        avg_parquet_range_bytes,
        max_parquet_range_bytes,
        sample_ranges,
    }
}

fn print_proxy_stats(stats: &[ProxyStats]) {
    println!(
        "| Mode | Total Reqs | GET | HEAD | Other | Parquet GETs | Parquet Bytes (MiB) | Meta GETs | Meta Bytes (KiB) | Total Bytes (MiB) | Parquet GET Min/Med/Avg/Max (KiB) | Proxy Wall (ms) |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |");
    let kib =
        |v: Option<u64>| v.map_or_else(|| "-".to_owned(), |x| format!("{:.1}", x as f64 / 1024.0));
    let kib_f = |v: Option<f64>| v.map_or_else(|| "-".to_owned(), |x| format!("{:.1}", x / 1024.0));
    for s in stats {
        println!(
            "| {} | {} | {} | {} | {} | {} | {:.2} | {} | {:.1} | {:.2} | {}/{}/{}/{} | {:.1} |",
            s.mode,
            s.total_requests,
            s.get_requests,
            s.head_requests,
            s.other_requests,
            s.parquet_get_requests,
            s.parquet_get_bytes as f64 / (1024.0 * 1024.0),
            s.metadata_get_requests,
            s.metadata_get_bytes as f64 / 1024.0,
            s.total_resp_bytes as f64 / (1024.0 * 1024.0),
            kib(s.min_parquet_range_bytes),
            kib(s.median_parquet_range_bytes),
            kib_f(s.avg_parquet_range_bytes),
            kib(s.max_parquet_range_bytes),
            s.wall_ms,
        );
    }
    for s in stats {
        println!(
            "  Mode {} sample Parquet GETs: {:?}",
            s.mode, s.sample_ranges
        );
    }
}

struct Stack {
    repo: PathBuf,
    directory: PathBuf,
    project: String,
    needs_cleanup: bool,
}

impl Stack {
    fn new() -> Result<Self> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let random = Command::new("openssl")
            .args(["rand", "-hex", "86"])
            .output()
            .context("run openssl rand")?;
        ensure!(random.status.success(), "openssl rand failed");
        let random = std::str::from_utf8(&random.stdout)?.trim();
        ensure!(
            random.len() == 172 && random.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "invalid openssl rand output"
        );
        let project = format!("rdl-perf-{}", &random[..16]);
        let directory = std::env::temp_dir().join(&project);
        fs::create_dir(&directory)?;
        let stack = Self {
            repo,
            directory,
            project,
            needs_cleanup: false,
        };
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut env = options.open(stack.env_path())?;
        for (key, component) in [
            ("RUSTFS_IMAGE", "rustfs"),
            ("POSTGRES_IMAGE", "postgres"),
            ("LAKEKEEPER_IMAGE", "lakekeeper"),
        ] {
            let prefix = format!("{component} = \"");
            let image = LOCK
                .lines()
                .find_map(|line| line.strip_prefix(&prefix)?.split('"').next())
                .with_context(|| format!("missing {component} image in versions.lock"))?;
            ensure!(image.contains("@sha256:"), "unpinned {component} image");
            writeln!(env, "{key}={image}")?;
        }
        writeln!(env, "POSTGRES_USER=rdl_perf")?;
        writeln!(env, "POSTGRES_PASSWORD={}", &random[16..64])?;
        writeln!(env, "LAKEKEEPER__PG_ENCRYPTION_KEY={}", &random[64..112])?;
        writeln!(env, "RUSTFS_ACCESS_KEY={}", &random[112..132])?;
        writeln!(env, "RUSTFS_SECRET_KEY={}", &random[132..172])?;
        Ok(stack)
    }

    fn env_path(&self) -> PathBuf {
        self.directory.join(".env")
    }

    fn load_config(&self, overrides: &[(&str, &str)]) -> Result<Config> {
        let mut saved: Vec<(&str, Option<std::ffi::OsString>)> =
            Vec::with_capacity(overrides.len() + 1);
        saved.push(("RDL_ENV_FILE", std::env::var_os("RDL_ENV_FILE")));
        for (k, _) in overrides {
            saved.push((k, std::env::var_os(k)));
        }

        // SAFETY: `it_scan_perf` is the sole test in this integration test binary and loads
        // all Config instances on the main test thread before starting the Tokio runtime.
        unsafe {
            std::env::set_var("RDL_ENV_FILE", self.env_path());
            for (k, v) in overrides {
                std::env::set_var(k, v);
            }
        }
        let result = Config::from_env().context("load test stack Config");
        // SAFETY: restoring the process environment on the single test thread.
        unsafe {
            for (k, previous) in saved {
                match previous {
                    Some(value) => std::env::set_var(k, value),
                    None => std::env::remove_var(k),
                }
            }
        }
        result
    }

    fn compose_output(&self, args: &[&str]) -> Result<std::process::Output> {
        let mut command = Command::new("docker");
        command
            .current_dir(&self.repo)
            .args(["compose", "--env-file"])
            .arg(self.env_path())
            .args(["-p", &self.project, "-f", "deploy/compose.yaml"])
            .args(args);
        for key in [
            "RUSTFS_IMAGE",
            "POSTGRES_IMAGE",
            "LAKEKEEPER_IMAGE",
            "POSTGRES_USER",
            "POSTGRES_PASSWORD",
            "LAKEKEEPER__PG_ENCRYPTION_KEY",
            "RUSTFS_ACCESS_KEY",
            "RUSTFS_SECRET_KEY",
        ] {
            command.env_remove(key);
        }
        command.output().context("run Docker Compose")
    }

    fn compose(&self, args: &[&str]) -> Result<()> {
        let output = self.compose_output(args)?;
        ensure!(
            output.status.success(),
            "docker compose {args:?} exited with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }

    fn rustfs_container_id(&self) -> Result<String> {
        let ps = self.compose_output(&["ps", "-q", "rustfs"])?;
        ensure!(ps.status.success(), "docker compose ps -q rustfs failed");
        let short_id = std::str::from_utf8(&ps.stdout)?.trim().to_owned();
        ensure!(!short_id.is_empty(), "empty rustfs container id");
        let inspect = Command::new("docker")
            .args(["inspect", "--format", "{{.Id}}", &short_id])
            .output()
            .context("docker inspect rustfs")?;
        ensure!(inspect.status.success(), "docker inspect rustfs failed");
        Ok(std::str::from_utf8(&inspect.stdout)?.trim().to_owned())
    }

    fn up(&mut self) -> Result<()> {
        self.needs_cleanup = true;
        self.compose(&["up", "-d", "--wait", "--wait-timeout", "120"])
    }

    fn down(&mut self) -> Result<()> {
        self.needs_cleanup = false;
        let result = self.compose(&["down", "-v"]);
        if result.is_err() {
            eprintln!("docker compose down -v failed for project {}", self.project);
        }
        result
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        if self.needs_cleanup {
            let _ = self.down();
        }
        if let Err(error) = fs::remove_dir_all(&self.directory) {
            eprintln!("could not remove temporary test directory: {error}");
        }
    }
}
