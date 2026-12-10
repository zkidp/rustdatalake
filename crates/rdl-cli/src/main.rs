use std::{path::PathBuf, process::ExitCode, time::Duration};

use clap::{Parser, Subcommand, ValueEnum};
use rdl_common::{CatalogKind, Config};
use rdl_init::{InitError, S3HealthPath, StepOutcome};

mod bench;
mod compaction;
mod fraud;
mod lifecycle;
mod migrate;
mod seed;
mod sql;

#[derive(Parser)]
#[command(
    version,
    about = "A zero-JVM lakehouse in a box",
    disable_help_subcommand = true
)]
struct Cli {
    /// Project root (otherwise search upward for deploy/compose.yaml).
    #[arg(long, global = true)]
    project_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the lakehouse services.
    Up {
        #[arg(long, value_enum)]
        stream: Option<Stream>,
        #[arg(long)]
        compaction: bool,
        #[arg(long, value_enum)]
        seed: Option<seed::Dataset>,
        /// Maximum health wait per service, in seconds.
        #[arg(long, default_value_t = 120, value_parser = clap::value_parser!(u64).range(1..))]
        timeout: u64,
    },
    /// Initialize the lakehouse.
    Init {
        /// Maximum health wait per service, in seconds.
        #[arg(long = "timeout", alias = "timeout-secs", default_value_t = 120, value_parser = clap::value_parser!(u64).range(1..))]
        timeout_secs: u64,
        /// Override S3 readiness probe path (defaults to /minio/health/ready for MinIO, /health/ready for RustFS).
        #[arg(long)]
        s3_health_path: Option<String>,
    },
    /// Load a sample dataset.
    Seed(seed::SeedArgs),
    /// Open a SQL terminal or execute a query.
    Sql(sql::SqlArgs),
    /// Compact an Iceberg table.
    Compact {
        table: String,
        #[arg(long, default_value = "128MB")]
        target_file_size: String,
        /// Minimum small file count required to trigger compaction (default: 2).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        min_files: Option<u32>,
    },
    /// Show service and warehouse status.
    Status,
    /// Stop the lakehouse services.
    Down {
        #[arg(long)]
        volumes: bool,
        #[arg(long)]
        yes: bool,
    },
    /// Migrate Iceberg tables from a Hive Metastore + S3 stack.
    Migrate(migrate::MigrateArgs),
    /// Run benchmarks.
    Bench(bench::BenchArgs),
    /// Internal containerized DataFusion benchmark worker.
    #[command(hide = true, name = "bench-worker")]
    BenchWorker(bench::BenchWorkerArgs),
}

#[derive(Clone, ValueEnum)]
enum Stream {
    Risingwave,
    Arroyo,
    Both,
}

async fn run_init(root: &std::path::Path, timeout_secs: u64) -> ExitCode {
    run_init_with_health(root, timeout_secs, None).await
}

async fn run_init_with_health(
    root: &std::path::Path,
    timeout_secs: u64,
    s3_health_path: Option<String>,
) -> ExitCode {
    match rdl_common::detect_catalog_kind(root) {
        Ok(CatalogKind::Rest) => {
            eprintln!("error: 该命令只用于本地栈（当前 RDL_CATALOG_KIND=rest）");
            return ExitCode::from(2);
        }
        Ok(CatalogKind::Local) => {}
        Err(error) => {
            eprintln!("✗ 读取配置：{error}");
            return ExitCode::FAILURE;
        }
    }
    let mut config = match Config::from_project(root) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("✗ 读取配置：{error}");
            return ExitCode::FAILURE;
        }
    };
    config.health_timeout = Duration::from_secs(timeout_secs);

    let bucket_step = match s3_health_path {
        Some(raw) => match S3HealthPath::parse(&raw) {
            Ok(health) => rdl_init::step_buckets_with_health(&config, &health).await,
            Err(error) => Err(error),
        },
        None => rdl_init::step_buckets(&config).await,
    };

    if report_step("创建存储桶", bucket_step)
        && report_step("引导 Lakekeeper", rdl_init::step_bootstrap(&config).await)
        && report_step("创建仓库", rdl_init::step_warehouse(&config).await)
        && report_step("创建命名空间", rdl_init::step_namespace(&config).await)
    {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

async fn run_stream_risingwave(root: &std::path::Path, timeout_secs: u64) -> ExitCode {
    let mut config = match Config::from_project(root) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("✗ 读取配置：{error}");
            return ExitCode::FAILURE;
        }
    };
    config.health_timeout = Duration::from_secs(timeout_secs);

    if report_step(
        "初始化 RisingWave 流作业",
        rdl_init::step_stream_risingwave(&config, root).await,
    ) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn report_step(name: &str, result: Result<StepOutcome, InitError>) -> bool {
    match result {
        Ok(outcome) => {
            let mark = if outcome == StepOutcome::Created {
                "✓"
            } else {
                "•"
            };
            println!("{mark} {name}：{outcome}");
            true
        }
        Err(error) => {
            eprintln!("✗ {name}：{error}");
            false
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn run_init_cmd(
    root: &std::path::Path,
    timeout_secs: u64,
    s3_health_path: Option<String>,
) -> ExitCode {
    run_init_with_health(root, timeout_secs, s3_health_path).await
}

#[tokio::main(flavor = "current_thread")]
async fn run_seed_cmd(root: &std::path::Path, args: seed::SeedArgs) -> anyhow::Result<()> {
    seed::run(root, args).await
}

#[tokio::main(flavor = "current_thread")]
async fn run_lifecycle_cmd(root: &std::path::Path, command: Command) -> anyhow::Result<()> {
    lifecycle::run(root, command).await
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    if let Command::Up {
        stream: Some(Stream::Arroyo | Stream::Both),
        ..
    } = &cli.command
    {
        eprintln!("error: Arroyo 推迟到 v1.1，见 docs/reports/T10.md");
        return ExitCode::from(2);
    }
    if let Command::BenchWorker(args) = cli.command {
        return match bench::run_worker(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("error: {error:#}");
                ExitCode::FAILURE
            }
        };
    }
    let rest_compatible = matches!(
        &cli.command,
        Command::Sql(_) | Command::Seed(_) | Command::Status
    );
    let local_only = matches!(
        &cli.command,
        Command::Up { .. } | Command::Down { .. } | Command::Init { .. } | Command::Compact { .. }
    );
    let root = match lifecycle::project_root(cli.project_dir.clone()) {
        Ok(root) => root,
        Err(error) => {
            if local_only
                && matches!(
                    rdl_common::detect_catalog_kind_from_env(),
                    Ok(CatalogKind::Rest)
                )
            {
                eprintln!("error: 该命令只用于本地栈（当前 RDL_CATALOG_KIND=rest）");
                return ExitCode::from(2);
            }
            if cli.project_dir.is_none()
                && rest_compatible
                && matches!(
                    rdl_common::detect_catalog_kind_from_env(),
                    Ok(CatalogKind::Rest)
                )
            {
                match std::env::current_dir() {
                    Ok(cwd) => cwd,
                    Err(io_err) => {
                        eprintln!("error: {io_err}");
                        return ExitCode::from(2);
                    }
                }
            } else {
                eprintln!("error: {error}");
                return ExitCode::from(2);
            }
        }
    };
    match cli.command {
        Command::Init {
            timeout_secs,
            s3_health_path,
        } => run_init_cmd(&root, timeout_secs, s3_health_path),
        Command::Seed(args) => match run_seed_cmd(&root, args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("error: {error:#}");
                ExitCode::FAILURE
            }
        },
        Command::Sql(args) => match sql::run(&root, args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("error: {error:#}");
                ExitCode::FAILURE
            }
        },
        Command::Migrate(args) => migrate::run(&root, args),
        Command::Bench(args) => match bench::run(&root, args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("error: {error:#}");
                ExitCode::FAILURE
            }
        },
        command => match run_lifecycle_cmd(&root, command) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("error: {error:#}");
                ExitCode::from(2)
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supports_version_flag() {
        match Cli::try_parse_from(["rdl", "--version"]) {
            Err(err) => assert_eq!(err.kind(), clap::error::ErrorKind::DisplayVersion),
            Ok(_) => panic!("expected --version to short-circuit with DisplayVersion"),
        }
    }

    #[test]
    fn lifecycle_arguments() {
        for name in ["up", "init"] {
            assert!(Cli::try_parse_from(["rdl", name, "--timeout", "0"]).is_err());
            assert!(Cli::try_parse_from(["rdl", name, "--timeout", "7"]).is_ok());
        }
        let cli = Cli::try_parse_from([
            "rdl",
            "down",
            "--volumes",
            "--yes",
            "--project-dir",
            "a path with spaces",
        ])
        .unwrap();
        assert_eq!(cli.project_dir, Some(PathBuf::from("a path with spaces")));
        assert!(matches!(
            cli.command,
            Command::Down {
                volumes: true,
                yes: true
            }
        ));
        assert!(Cli::try_parse_from(["rdl", "up", "--stream", "unknown"]).is_err());
        assert!(Cli::try_parse_from(["rdl", "up", "--stream", "arroyo"]).is_ok());
        assert!(Cli::try_parse_from(["rdl", "up", "--stream", "both"]).is_ok());
        assert!(Cli::try_parse_from(["rdl", "up", "--seed", "tpch-sf1"]).is_ok());
        assert!(Cli::try_parse_from(["rdl", "up", "--seed", "tpch-sf0.1"]).is_ok());
        assert!(Cli::try_parse_from(["rdl", "up", "--seed", "unknown"]).is_err());
    }

    #[test]
    fn bench_subcommand_arguments() {
        assert!(
            Cli::try_parse_from(["rdl", "bench", "all", "--profile", "local", "--dry-run"]).is_ok()
        );
        assert!(
            Cli::try_parse_from(["rdl", "bench", "r", "--profile", "cloud", "--seed", "42"])
                .is_ok()
        );
        assert!(Cli::try_parse_from(["rdl", "bench", "j"]).is_ok());
        assert!(Cli::try_parse_from(["rdl", "bench", "m"]).is_ok());
        assert!(Cli::try_parse_from(["rdl", "bench", "report", "results/local/run1"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "rdl",
                "bench",
                "report",
                "results/local/run2",
                "--compare",
                "results/local/run1",
                "--output",
                "out/report",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from(["rdl", "bench", "backfill-image-sizes", "results/local/run2",])
                .is_ok()
        );
    }

    #[test]
    fn bank_workload_arguments() {
        for args in [
            &["rdl", "seed", "bank-sf1"][..],
            &["rdl", "seed", "bank-sf10", "--replace"],
            &["rdl", "bench", "run", "--workload", "bank", "--dry-run"],
            &["rdl", "bench", "all", "--workload", "bank", "--scale", "10"],
            &["rdl", "bench", "r", "--workload", "tpch"],
        ] {
            assert!(Cli::try_parse_from(args).is_ok(), "{args:?}");
        }
        assert!(Cli::try_parse_from(["rdl", "bench", "all", "--workload", "tpcds"]).is_err());
        assert!(Cli::try_parse_from(["rdl", "up", "--seed", "bank-sf1"]).is_err());
    }
}
