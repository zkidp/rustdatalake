use std::process::ExitCode;

use clap::{Parser, Subcommand, ValueEnum};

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
    Init,
    /// Load a sample dataset.
    Seed { dataset: String },
    /// Open a SQL terminal or execute a query.
    Sql {
        #[arg(short = 'e', value_name = "QUERY")]
        query: Option<String>,
    },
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

fn main() -> ExitCode {
    match run(Cli::parse().command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(2)
        }
    }
}
