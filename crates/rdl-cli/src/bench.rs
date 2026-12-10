use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use clap::{Args, Subcommand, ValueEnum};
use rdl_bench::{
    BenchError, BenchOptions, ReportOptions, StackSelection, WorkerSchedule, Workload,
    backfill_image_sizes, format_comparison_markdown, format_summary_table, generate_report,
    prepare_bench, run_prepared_bench, run_worker_probe, run_worker_schedule,
};
use rdl_common::Config;

#[derive(Args)]
pub(crate) struct BenchArgs {
    #[command(subcommand)]
    command: BenchCommand,
}

#[derive(Subcommand)]
enum BenchCommand {
    /// Benchmark Stack R (all-Rust: RustFS + Lakekeeper + DataFusion).
    R(BenchRunArgs),
    /// Benchmark Stack J (JVM baseline: MinIO + Hive Metastore + Spark SQL).
    J(BenchRunArgs),
    /// Benchmark Stack M (ablation: MinIO + Lakekeeper + DataFusion).
    M(BenchRunArgs),
    /// Benchmark all stacks (R, M, J default & tuned; plus R spill for the bank workload).
    #[command(alias = "run")]
    All(BenchRunArgs),
    /// Generate SVG charts and Markdown report from a benchmark results directory.
    Report(BenchReportArgs),
    /// Recompute compressed image download sizes from manifest.json and rewrite summary.csv.
    #[command(name = "backfill-image-sizes")]
    BackfillImageSizes(BackfillImageSizesArgs),
    /// Real-time fraud / AML benchmark (T33; see docs/FRAUD.md and bench/fraud/CONTRACT.md).
    Fraud(Box<crate::fraud::FraudArgs>),
    /// Re-derive Stack J spill bytes and join operators in bank_queries.csv from the saved Spark event logs.
    #[command(name = "bank-spark-attribution")]
    BankSparkAttribution(BackfillImageSizesArgs),
}

#[derive(Args)]
struct BenchRunArgs {
    /// Benchmark profile (`local` or `cloud`).
    #[arg(long, value_enum, default_value_t = ProfileArg::Local)]
    profile: ProfileArg,
    /// Override random seed for reproducible stack and query ordering.
    #[arg(long)]
    seed: Option<u64>,
    /// Override output directory (defaults to `results/<profile>/<timestamp>`).
    #[arg(long)]
    output: Option<PathBuf>,
    /// Override idle wait duration in seconds (defaults to profile setting, 300s).
    #[arg(long)]
    idle_wait_secs: Option<u64>,
    /// Workload: `tpch` (22 TPC-H queries, default) or `bank` (T29 daily P&L job P1-P12).
    #[arg(long, value_enum, default_value_t = WorkloadArg::Tpch)]
    workload: WorkloadArg,
    /// Override the profile's scale factors (repeatable, e.g. `--scale 10`).
    #[arg(long = "scale")]
    scales: Vec<String>,
    /// Print the deterministic execution plan without starting containers.
    #[arg(long)]
    dry_run: bool,
}

#[derive(Args)]
struct BenchReportArgs {
    /// Benchmark results directory containing manifest.json, summary.csv, and queries.csv.
    results_dir: PathBuf,
    /// Output directory for README.md and charts/*.svg (defaults to `<results-dir>/report`).
    #[arg(long)]
    output: Option<PathBuf>,
    /// Optional rerun results directory for reproducibility deviation comparison (> 15% flagged).
    #[arg(long)]
    compare: Option<PathBuf>,
}

#[derive(Args)]
struct BackfillImageSizesArgs {
    /// Benchmark results directory containing manifest.json and summary.csv.
    results_dir: PathBuf,
}

#[derive(Args)]
pub(crate) struct BenchWorkerArgs {
    /// Directory containing TPC-H SQL files (`q01.sql`..`q22.sql`).
    #[arg(long)]
    queries_dir: PathBuf,
    /// Per-query execution timeout in seconds.
    #[arg(long, default_value_t = 600)]
    timeout_secs: u64,
    /// Run cold-start probe (`SELECT 1` + `information_schema.tables`) and exit.
    #[arg(long)]
    probe: bool,
    /// JSON-encoded WorkerSchedule describing rounds and query order.
    #[arg(long)]
    schedule_json: Option<String>,
}

#[derive(Clone, Copy, ValueEnum)]
enum WorkloadArg {
    Tpch,
    Bank,
}

impl From<WorkloadArg> for Workload {
    fn from(arg: WorkloadArg) -> Self {
        match arg {
            WorkloadArg::Tpch => Self::Tpch,
            WorkloadArg::Bank => Self::Bank,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum ProfileArg {
    Local,
    Cloud,
}

impl ProfileArg {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Cloud => "cloud",
        }
    }
}

pub(crate) fn run(root: &Path, args: BenchArgs) -> Result<()> {
    match args.command {
        BenchCommand::R(run_args) => run_bench(root, StackSelection::R, run_args),
        BenchCommand::J(run_args) => run_bench(root, StackSelection::J, run_args),
        BenchCommand::M(run_args) => run_bench(root, StackSelection::M, run_args),
        BenchCommand::All(run_args) => run_bench(root, StackSelection::All, run_args),
        BenchCommand::Report(report_args) => run_report(report_args),
        BenchCommand::Fraud(fraud_args) => crate::fraud::run(root, *fraud_args),
        BenchCommand::BankSparkAttribution(attr_args) => {
            let queries_dir = root.join("bench").join("queries").join("bank");
            let n =
                rdl_bench::bank::reattribute_spark_event_logs(&attr_args.results_dir, &queries_dir)
                    .context("re-attribute Spark event logs")?;
            println!("Attributed {n} Stack J query rows; original kept as bank_queries.csv.orig");
            Ok(())
        }
        BenchCommand::BackfillImageSizes(backfill_args) => {
            run_backfill_image_sizes(root, backfill_args)
        }
    }
}

fn run_backfill_image_sizes(root: &Path, args: BackfillImageSizesArgs) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("build Tokio runtime for image-size backfill")?;

    let outcome = runtime
        .block_on(backfill_image_sizes(&args.results_dir, Some(root)))
        .context("backfill compressed image sizes")?;

    println!(
        "Original summary backed up to: {}",
        outcome.backup_path.display()
    );
    println!(
        "Updated summary written to:    {}",
        outcome.summary_path.display()
    );
    println!("Rows updated: {}", outcome.rows_updated);
    for (stack, bytes) in &outcome.stack_compressed_bytes {
        println!(
            "  stack {stack}: {bytes} bytes ({:.1} MiB)",
            *bytes as f64 / 1_048_576.0
        );
    }
    Ok(())
}

fn run_report(args: BenchReportArgs) -> Result<()> {
    let output_dir = args
        .output
        .unwrap_or_else(|| args.results_dir.join("report"));
    let mut options = ReportOptions::new(args.results_dir, output_dir);
    options.compare_dir = args.compare;

    let generated = generate_report(&options).context("generate benchmark report")?;

    println!("Report written to: {}", generated.readme_path.display());
    for chart in &generated.chart_paths {
        println!("Chart written to:  {}", chart.display());
    }

    if let Some(cmp) = &generated.comparison {
        println!();
        print!("{}", format_comparison_markdown(cmp));
    }

    Ok(())
}

fn run_bench(root: &Path, selection: StackSelection, args: BenchRunArgs) -> Result<()> {
    let options = BenchOptions {
        repo_root: root.to_path_buf(),
        selection,
        profile_name: args.profile.as_str().to_owned(),
        seed_override: args.seed,
        output_dir_override: args.output,
        idle_wait_override_secs: args.idle_wait_secs,
        dry_run: args.dry_run,
        workload: args.workload.into(),
        scales_override: (!args.scales.is_empty()).then(|| args.scales.clone()),
    };

    // Prepare stack configs while single-threaded before starting the Tokio runtime.
    let prepared = prepare_bench(&options).context("prepare benchmark session")?;

    println!(
        "Benchmark workload={} profile={} seed={} limits={} CPUs / {} GiB",
        prepared.workload,
        prepared.profile.name,
        prepared.profile.seed,
        prepared.profile.limits.cpus,
        prepared.profile.limits.memory_gb,
    );
    println!("Execution schedule ({} run(s)):", prepared.plan.runs.len());
    for (idx, scheduled) in prepared.plan.runs.iter().enumerate() {
        println!(
            "  {}. scale=SF{} stack={} config={}",
            idx + 1,
            scheduled.scale,
            scheduled.stack,
            scheduled.config
        );
        for (round_idx, queries) in scheduled.round_queries.iter().enumerate() {
            let label = if round_idx == 0 { "cold" } else { "warm" };
            let order: Vec<String> = queries
                .iter()
                .map(|q| prepared.workload.query_name(*q))
                .collect();
            println!("     round {round_idx} ({label}): {}", order.join(" "));
        }
    }

    if options.dry_run {
        return Ok(());
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("build Tokio runtime for benchmark")?;

    let outcome = runtime
        .block_on(run_prepared_bench(&prepared, |message| {
            println!("{message}");
        }))
        .context("execute benchmark suite")?;

    println!();
    println!(
        "Benchmark complete (sampler={}). Results written to: {}",
        outcome.sampler.as_str(),
        outcome.output_dir.display()
    );
    println!();
    print!("{}", format_summary_table(&outcome.summary_rows));

    if !outcome.diagnostics.is_empty() {
        eprintln!();
        eprintln!("Diagnostics ({} event(s)):", outcome.diagnostics.len());
        for diag in &outcome.diagnostics {
            eprintln!(
                "  [{} {} SF{} round {} {}] {}: {}",
                diag.stack,
                diag.config,
                diag.scale,
                diag.round,
                diag.query,
                diag.status,
                diag.detail
            );
        }
    }

    Ok(())
}

#[tokio::main(flavor = "multi_thread")]
pub(crate) async fn run_worker(args: BenchWorkerArgs) -> Result<()> {
    let config = Config::from_env().context("read worker connection settings from environment")?;
    if args.probe {
        run_worker_probe(&config)
            .await
            .context("DataFusion worker probe failed")?;
        return Ok(());
    }

    let raw_schedule = args
        .schedule_json
        .context("missing --schedule-json for bench-worker")?;
    let schedule: WorkerSchedule =
        serde_json::from_str(&raw_schedule).context("parse --schedule-json")?;
    let timeout = Duration::from_secs(args.timeout_secs);

    let mut stdout = io::stdout().lock();
    run_worker_schedule(&config, &args.queries_dir, &schedule, timeout, |event| {
        let line = serde_json::to_string(event).map_err(|e| BenchError::Json(e.to_string()))?;
        writeln!(stdout, "{line}").map_err(|source| BenchError::Io {
            path: PathBuf::from("<stdout>"),
            source,
        })?;
        stdout.flush().map_err(|source| BenchError::Io {
            path: PathBuf::from("<stdout>"),
            source,
        })
    })
    .await
    .context("execute DataFusion worker schedule")
}
