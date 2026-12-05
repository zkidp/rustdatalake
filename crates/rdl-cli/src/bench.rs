use std::{env, path::PathBuf};

use anyhow::{Context, Result};
use clap::{Args, ValueEnum};
use rdl_bench::{
    BenchOptions, StackSelection, format_summary_table, prepare_bench, run_prepared_bench,
};

#[derive(Args)]
pub(crate) struct BenchArgs {
    /// Stack to benchmark: r (all-Rust), j (JVM baseline), m (MinIO ablation), or all.
    #[arg(value_enum)]
    stack: StackArg,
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
    /// Print the deterministic execution plan without starting containers.
    #[arg(long)]
    dry_run: bool,
}

#[derive(Clone, Copy, ValueEnum)]
enum StackArg {
    R,
    J,
    M,
    All,
}

impl From<StackArg> for StackSelection {
    fn from(value: StackArg) -> Self {
        match value {
            StackArg::R => Self::R,
            StackArg::J => Self::J,
            StackArg::M => Self::M,
            StackArg::All => Self::All,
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

pub(crate) fn run(args: BenchArgs) -> Result<()> {
    let repo_root = find_repo_root()?;
    let options = BenchOptions {
        repo_root,
        selection: args.stack.into(),
        profile_name: args.profile.as_str().to_owned(),
        seed_override: args.seed,
        output_dir_override: args.output,
        idle_wait_override_secs: args.idle_wait_secs,
        dry_run: args.dry_run,
    };

    // Prepare stack configs while single-threaded before starting the Tokio runtime.
    let prepared = prepare_bench(&options).context("prepare benchmark session")?;

    println!(
        "Benchmark profile={} seed={} limits={} CPUs / {} GiB",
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
            let order: Vec<String> = queries.iter().map(|q| format!("q{q:02}")).collect();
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

fn find_repo_root() -> Result<PathBuf> {
    let cwd = env::current_dir().context("read current working directory")?;
    for ancestor in cwd.ancestors() {
        if ancestor.join("versions.lock").is_file()
            && ancestor.join("bench").join("profiles").is_dir()
        {
            return Ok(ancestor.to_path_buf());
        }
    }
    Ok(cwd)
}
