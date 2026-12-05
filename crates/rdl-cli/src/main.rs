use std::{process::ExitCode, time::Duration};

use clap::{Parser, Subcommand, ValueEnum};
use rdl_common::Config;
use rdl_init::{InitError, StepOutcome};

mod seed;
mod sql;

#[derive(Parser)]
#[command(
    about = "A zero-JVM lakehouse in a box",
    disable_help_subcommand = true
)]
struct Cli {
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
        seed: Option<UpDataset>,
    },
    /// Initialize the lakehouse.
    Init {
        /// Maximum health wait per service, in seconds.
        #[arg(long, default_value_t = 120, value_parser = clap::value_parser!(u64).range(1..))]
        timeout_secs: u64,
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
    },
    /// Show service and warehouse status.
    Status,
    /// Stop the lakehouse services.
    Down {
        #[arg(long)]
        volumes: bool,
    },
    /// Run benchmarks.
    Bench {
        #[arg(value_enum)]
        stack: Stack,
        #[arg(long, value_enum)]
        profile: Option<Profile>,
    },
}

#[derive(Clone, ValueEnum)]
enum Stream {
    Risingwave,
    Arroyo,
    Both,
}

#[derive(Clone, ValueEnum)]
enum UpDataset {
    TpchSf1,
}

#[derive(Clone, ValueEnum)]
enum Stack {
    R,
    J,
    M,
    All,
}

#[derive(Clone, ValueEnum)]
enum Profile {
    Local,
    Cloud,
}

fn run(_command: Command) -> anyhow::Result<()> {
    anyhow::bail!("not implemented")
}

#[tokio::main(flavor = "current_thread")]
async fn run_init(timeout_secs: u64) -> ExitCode {
    let mut config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("✗ 读取配置：{error}");
            return ExitCode::FAILURE;
        }
    };
    config.health_timeout = Duration::from_secs(timeout_secs);

    if report_step("创建存储桶", rdl_init::step_buckets(&config).await)
        && report_step("引导 Lakekeeper", rdl_init::step_bootstrap(&config).await)
        && report_step("创建仓库", rdl_init::step_warehouse(&config).await)
        && report_step("创建命名空间", rdl_init::step_namespace(&config).await)
    {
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

fn main() -> ExitCode {
    let command = match Cli::parse().command {
        Command::Init { timeout_secs } => return run_init(timeout_secs),
        Command::Seed(args) => {
            return match seed::run(args) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("error: {error:#}");
                    ExitCode::FAILURE
                }
            };
        }
        Command::Sql(args) => {
            return match sql::run(args) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("error: {error:#}");
                    ExitCode::FAILURE
                }
            };
        }
        command => command,
    };
    match run(command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(2)
        }
    }
}
