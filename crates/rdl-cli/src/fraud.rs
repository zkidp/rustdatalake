//! `rdl bench fraud …`: real-time fraud / AML benchmark (T33, design in docs/FRAUD.md,
//! contract in bench/fraud/CONTRACT.md).

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicBool},
};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use rdl_fraud::{
    check::{self, CheckOptions, CheckOutcome},
    config::FraudProfile,
    load::{self, LoadOptions, WorkloadKind},
    refengine::{self, RefEngineOptions},
    results::{read_json, write_json},
    run::{self, RunOptions},
    serve::{self, ServeOptions},
    source::{DatasetPaths, SourceKind, expand_home},
    training::{self, Split},
};

#[derive(Args)]
pub(crate) struct FraudArgs {
    #[command(subcommand)]
    command: FraudCommand,
}

#[derive(Subcommand)]
enum FraudCommand {
    /// Run rate tiers for one comparison group: start, warm up, measure, check, tear down.
    Run(RunArgs),
    /// Decision service (POST /decide).
    Serve(ServeArgs),
    /// Open-loop load generator (W1 via the decision service, W2 straight to the broker).
    Load(LoadArgs),
    /// Consistency check of a tier directory against the reference implementation.
    Check(CheckArgs),
    /// Built-in reference engine of the `ref` group.
    #[command(name = "ref-engine")]
    RefEngine(RefEngineArgs),
    /// Export model-training features (20 features + label) for a W1 source.
    Features(FeaturesArgs),
    /// Compute long-term account profiles for a W1 source.
    Profiles(ProfilesArgs),
    /// Parse a whole dataset file with the replay mapping and print counts as JSON.
    Inspect(InspectArgs),
    /// Compare an XGBoost JSON model with train.py predictions (fails above 1e-6).
    #[command(name = "model-check")]
    ModelCheck(ModelCheckArgs),
}

#[derive(Args, Clone)]
struct DatasetArgs {
    /// Sparkov directory (fraudTrain.csv / fraudTest.csv).
    #[arg(long, default_value = "~/datasets/sparkov")]
    sparkov_dir: PathBuf,
    /// IBM AML transactions file used for replay.
    #[arg(long, default_value = "~/datasets/ibm-aml/HI-Small_Trans.csv")]
    ibm_aml_file: PathBuf,
}

impl DatasetArgs {
    fn paths(&self) -> DatasetPaths {
        DatasetPaths {
            sparkov_dir: expand_home(&self.sparkov_dir),
            ibm_aml_file: expand_home(&self.ibm_aml_file),
        }
    }
}

#[derive(Args)]
struct RunArgs {
    /// Group directory name under bench/fraud/groups (e.g. `ref`).
    #[arg(long)]
    group: String,
    /// `w1` (transaction fraud, synchronous) or `w2` (AML, asynchronous alerts).
    #[arg(long, default_value = "w1")]
    workload: String,
    /// `synthetic`, `sparkov` (W1) or `ibm-aml` (W2).
    #[arg(long, default_value = "synthetic")]
    source: String,
    /// Comma-separated rate tiers (events/s); defaults to the profile's.
    #[arg(long, value_delimiter = ',')]
    rates: Vec<u32>,
    /// Profile name under bench/fraud/profiles or a path to a .toml file.
    #[arg(long, default_value = "rdl-dev2")]
    profile: String,
    /// CPU layout from the profile (`vcpu4`, `vcpu8`); defaults to the profile's.
    #[arg(long)]
    layout: Option<String>,
    /// Output directory (default `results/fraud/<profile>/<timestamp>`).
    #[arg(long)]
    output: Option<PathBuf>,
    /// XGBoost JSON model; without it the built-in logistic fallback is used.
    #[arg(long)]
    model: Option<PathBuf>,
    /// Override warmup seconds.
    #[arg(long)]
    warmup: Option<u64>,
    /// Override measurement seconds.
    #[arg(long)]
    duration: Option<u64>,
    #[command(flatten)]
    datasets: DatasetArgs,
}

#[derive(Args)]
struct ServeArgs {
    #[arg(long, default_value = "127.0.0.1:18080")]
    listen: SocketAddr,
    /// `redis://host:port` or `pg://user@host:port/db`.
    #[arg(long)]
    feature_store: String,
    /// Kafka bootstrap (`host:port`); omit to disable producing (dry runs only).
    #[arg(long)]
    broker: Option<String>,
    #[arg(long, default_value = "rdl-dev2")]
    profile: String,
    /// Long-term profiles CSV (`rdl bench fraud profiles`).
    #[arg(long)]
    profiles_file: Option<PathBuf>,
    #[arg(long)]
    model: Option<PathBuf>,
    /// Where `/admin/dump` writes stage histograms.
    #[arg(long)]
    results_dir: Option<PathBuf>,
    #[arg(long)]
    store_pool: Option<usize>,
}

#[derive(Args)]
struct LoadArgs {
    /// JSON-encoded options written by `rdl bench fraud run` (other flags are ignored).
    #[arg(long)]
    options_file: Option<PathBuf>,
    #[arg(long, default_value_t = 500)]
    rate: u32,
    /// Measurement seconds.
    #[arg(long, default_value_t = 60)]
    duration: u64,
    #[arg(long, default_value_t = 10)]
    warmup: u64,
    #[arg(long, default_value = "synthetic")]
    source: String,
    #[arg(long, default_value = "w1")]
    workload: String,
    #[arg(long, default_value = "adhoc")]
    group: String,
    #[arg(long, default_value = "http://127.0.0.1:18080")]
    target: String,
    #[arg(long, default_value = "127.0.0.1:19092")]
    broker: String,
    #[arg(long, default_value = "redis://127.0.0.1:6379")]
    feature_store: String,
    #[arg(long, default_value = "results/fraud/adhoc")]
    results_dir: PathBuf,
    #[arg(long, default_value = "rdl-dev2")]
    profile: String,
    #[command(flatten)]
    datasets: DatasetArgs,
}

#[derive(Args)]
struct CheckArgs {
    /// Tier directory written by `rdl bench fraud run` (contains check_options.json).
    #[arg(long)]
    results: PathBuf,
    /// Override the feature store URL.
    #[arg(long)]
    feature_store: Option<String>,
    /// Override the broker address.
    #[arg(long)]
    broker: Option<String>,
    /// Skip the offline decision check.
    #[arg(long)]
    no_offline: bool,
}

#[derive(Args)]
struct RefEngineArgs {
    #[arg(long, default_value = "127.0.0.1:19092")]
    broker: String,
    #[arg(long, default_value = "redis://127.0.0.1:6379")]
    redis: String,
    #[arg(long, default_value = "rdl-dev2")]
    profile: String,
}

#[derive(Args)]
struct FeaturesArgs {
    #[arg(long, default_value = "synthetic")]
    source: String,
    /// `train` or `test`.
    #[arg(long, default_value = "train")]
    split: String,
    #[arg(long)]
    out: PathBuf,
    /// Number of synthetic events (synthetic source only).
    #[arg(long, default_value_t = 200_000)]
    events: u64,
    #[arg(long, default_value = "rdl-dev2")]
    profile: String,
    #[command(flatten)]
    datasets: DatasetArgs,
}

#[derive(Args)]
struct InspectArgs {
    /// `sparkov` (inspects fraudTrain.csv and fraudTest.csv) or `ibm-aml` (the --ibm-aml-file).
    #[arg(long)]
    source: String,
    #[arg(long, default_value = "rdl-dev2")]
    profile: String,
    #[command(flatten)]
    datasets: DatasetArgs,
}

#[derive(Args)]
struct ModelCheckArgs {
    #[arg(long)]
    model: PathBuf,
    /// `test_predictions.csv` written by bench/fraud/model/train.py.
    #[arg(long)]
    predictions: PathBuf,
}

#[derive(Args)]
struct ProfilesArgs {
    #[arg(long, default_value = "synthetic")]
    source: String,
    #[arg(long)]
    out: PathBuf,
    #[arg(long, default_value = "rdl-dev2")]
    profile: String,
    #[command(flatten)]
    datasets: DatasetArgs,
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("build Tokio runtime")
}

fn load_profile(root: &Path, name: &str) -> Result<(PathBuf, FraudProfile)> {
    let path = FraudProfile::path_for(root, name);
    let p = FraudProfile::load(&path)
        .with_context(|| format!("load fraud profile {}", path.display()))?;
    Ok((path, p))
}

pub(crate) fn run(root: &Path, args: FraudArgs) -> Result<()> {
    match args.command {
        FraudCommand::Run(a) => cmd_run(root, a),
        FraudCommand::Serve(a) => cmd_serve(root, a),
        FraudCommand::Load(a) => cmd_load(root, a),
        FraudCommand::Check(a) => cmd_check(a),
        FraudCommand::RefEngine(a) => cmd_ref_engine(root, a),
        FraudCommand::Features(a) => {
            let (_, p) = load_profile(root, &a.profile)?;
            let n = training::write_features(
                SourceKind::parse(&a.source)?,
                &p.synthetic,
                &a.datasets.paths(),
                Split::parse(&a.split)?,
                a.events,
                &a.out,
            )?;
            println!("Wrote {n} rows to {}", a.out.display());
            Ok(())
        }
        FraudCommand::Inspect(a) => cmd_inspect(root, a),
        FraudCommand::ModelCheck(a) => {
            let model = rdl_fraud::xgb::XgbModel::load(&a.model)?;
            let (n, worst) = rdl_fraud::xgb::compare_predictions(&model, &a.predictions)?;
            println!(
                "{n} rows, {} trees, max |rust - python| = {worst:e}",
                model.num_trees()
            );
            if worst > 1e-6 {
                bail!("prediction difference {worst} exceeds 1e-6");
            }
            Ok(())
        }
        FraudCommand::Profiles(a) => {
            let (_, p) = load_profile(root, &a.profile)?;
            let profiles = training::profiles_for(
                SourceKind::parse(&a.source)?,
                &p.synthetic,
                &a.datasets.paths(),
            )?;
            profiles.save(&a.out)?;
            println!(
                "Wrote {} account profiles to {}",
                profiles.len(),
                a.out.display()
            );
            Ok(())
        }
    }
}

fn cmd_run(root: &Path, a: RunArgs) -> Result<()> {
    let (profile_path, profile) = load_profile(root, &a.profile)?;
    let output_dir = a.output.unwrap_or_else(|| {
        root.join("results")
            .join("fraud")
            .join(&profile.name)
            .join(chrono_stamp())
    });
    let opts = RunOptions {
        repo_root: root.to_path_buf(),
        group: a.group,
        workload: WorkloadKind::parse(&a.workload)?,
        source: SourceKind::parse(&a.source)?,
        rates: if a.rates.is_empty() {
            profile.run.rates.clone()
        } else {
            a.rates
        },
        profile_path,
        layout: a.layout,
        output_dir,
        datasets: a.datasets.paths(),
        model_file: a.model,
        warmup_secs: a.warmup,
        measure_secs: a.duration,
        rdl_exe: std::env::current_exe().context("locate the rdl executable")?,
    };
    println!(
        "Fraud benchmark group={} workload={} source={} rates={:?} → {}",
        opts.group,
        opts.workload.as_str(),
        opts.source.as_str(),
        opts.rates,
        opts.output_dir.display()
    );
    let summary = runtime()?.block_on(run::run(&opts))?;
    for t in &summary.tiers {
        println!(
            "  rate {:>6}: check {} | offline decisions {} | ref late {} | engine late {}",
            t.rate,
            t.check,
            t.offline_decisions,
            t.ref_late,
            t.engine_late
                .map_or_else(|| "n/a".into(), |v| v.to_string())
        );
        if let Some(e) = &t.error {
            println!("    error: {e}");
        }
        for d in t.diffs.iter().chain(&t.offline_diffs) {
            println!("    {d}");
        }
    }
    println!("Results written to: {}", summary.output_dir.display());
    if !summary.all_match() {
        bail!("consistency check failed (see tier.json / check.json)");
    }
    Ok(())
}

fn chrono_stamp() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    format!("{now}")
}

fn cmd_serve(root: &Path, a: ServeArgs) -> Result<()> {
    let (_, profile) = load_profile(root, &a.profile)?;
    let opts = ServeOptions {
        listen: a.listen,
        feature_store: a.feature_store,
        store_pool: a.store_pool.unwrap_or(profile.run.store_pool),
        broker: a.broker,
        profiles_file: a.profiles_file,
        model_file: a.model,
        rules: profile.w1,
        results_dir: a.results_dir,
    };
    eprintln!("decision service listening on {}", opts.listen);
    runtime()?.block_on(serve::run(opts))?;
    Ok(())
}

fn cmd_load(root: &Path, a: LoadArgs) -> Result<()> {
    let opts: LoadOptions = match &a.options_file {
        Some(f) => read_json(f)?,
        None => {
            let (_, p) = load_profile(root, &a.profile)?;
            LoadOptions {
                group: a.group,
                workload: WorkloadKind::parse(&a.workload)?,
                source: SourceKind::parse(&a.source)?,
                rate: a.rate,
                warmup_secs: a.warmup,
                measure_secs: a.duration,
                target: a.target,
                broker: a.broker,
                feature_store: a.feature_store,
                results_dir: a.results_dir,
                synthetic: p.synthetic,
                datasets: a.datasets.paths(),
                probe_accounts: p.probe.accounts,
                probe_interval_ms: p.probe.interval_ms,
                probe_poll_ms: p.probe.poll_ms,
                probe_timeout_ms: p.probe.timeout_ms,
                request_timeout_ms: p.run.request_timeout_ms,
                alert_drain_secs: p.run.alert_drain_secs,
            }
        }
    };
    let r = runtime()?.block_on(load::run(&opts))?;
    println!(
        "sent {} completed {} errors {} achieved {:.1}/s worst dispatch lag {:.1} ms",
        r.sent,
        r.completed,
        r.errors,
        r.achieved_rate(),
        r.worst_dispatch_lag_ms
    );
    for l in &r.latency {
        println!(
            "  latency {}: p50 {:.2} p95 {:.2} p99 {:.2} p99.9 {:.2} max {:.2} ms (n={})",
            l.stage, l.p50_ms, l.p95_ms, l.p99_ms, l.p999_ms, l.max_ms, l.count
        );
    }
    if let Some(f) = &r.freshness {
        println!(
            "  freshness: p50 {:.1} p95 {:.1} p99 {:.1} max {:.1} ms (probes {}, timeouts {})",
            f.p50_ms, f.p95_ms, f.p99_ms, f.max_ms, f.probes, f.timeouts
        );
    }
    for al in &r.alerts {
        println!(
            "  alerts {}: {} p50 {:.1} p99 {:.1} max {:.1} ms (unmatched {})",
            al.rule, al.alerts, al.p50_ms, al.p99_ms, al.max_ms, al.unmatched
        );
    }
    Ok(())
}

fn print_outcome(o: &CheckOutcome) {
    for r in &o.rows {
        println!(
            "  {:<22} expected {:>8} actual {:>8} mismatches {:>6}  {}",
            r.table, r.expected_rows, r.actual_rows, r.mismatches, r.status
        );
    }
    for d in &o.diffs {
        println!("    {d}");
    }
    println!("  offline decisions: {}", o.offline_status());
    for d in &o.offline_diffs {
        println!("    {d}");
    }
    println!(
        "  reference events {} (late {}), engine-reported late {}",
        o.ref_events,
        o.ref_late,
        o.engine_late
            .map_or_else(|| "n/a".into(), |v| v.to_string())
    );
}

fn cmd_check(a: CheckArgs) -> Result<()> {
    let mut opts: CheckOptions = read_json(&a.results.join("check_options.json"))
        .context("read check_options.json from the tier directory")?;
    if let Some(s) = a.feature_store {
        opts.feature_store = s;
    }
    if let Some(b) = a.broker {
        opts.broker = b;
    }
    if a.no_offline {
        opts.serve_url = None;
    }
    let outcome = runtime()?.block_on(check::run(&opts))?;
    write_json(&a.results.join("check.json"), &outcome)?;
    print_outcome(&outcome);
    let offline_ok = outcome.offline_checked == 0 || outcome.offline_mismatches == 0;
    if outcome.status() != "MATCH" || !offline_ok {
        bail!(
            "tables {} / offline decisions {}",
            outcome.status(),
            outcome.offline_status()
        );
    }
    println!("MATCH");
    Ok(())
}

fn cmd_ref_engine(root: &Path, a: RefEngineArgs) -> Result<()> {
    let (_, p) = load_profile(root, &a.profile)?;
    let stop = Arc::new(AtomicBool::new(false));
    let opts = RefEngineOptions {
        broker: a.broker,
        redis_url: a.redis,
        thresholds: p.w2,
        max_wait_ms: 100,
    };
    runtime()?.block_on(async move {
        tokio::select! {
            r = refengine::run(opts, stop) => r,
            _ = tokio::signal::ctrl_c() => Ok(()),
        }
    })?;
    Ok(())
}

fn cmd_inspect(root: &Path, a: InspectArgs) -> Result<()> {
    let paths = a.datasets.paths();
    match SourceKind::parse(&a.source)? {
        SourceKind::Sparkov => {
            for p in [paths.sparkov_history(), paths.sparkov_replay()] {
                let s = rdl_fraud::source::inspect::sparkov(&p)?;
                println!("{}", serde_json::to_string_pretty(&s)?);
            }
        }
        SourceKind::IbmAml => {
            let (_, p) = load_profile(root, &a.profile)?;
            let s = rdl_fraud::source::inspect::ibm_aml(
                &paths.ibm_aml_file,
                (p.w2.structuring_min_cents, p.w2.structuring_max_cents),
            )?;
            println!("{}", serde_json::to_string_pretty(&s)?);
        }
        SourceKind::Synthetic => bail!("inspect reads dataset files (sparkov | ibm-aml)"),
    }
    Ok(())
}
