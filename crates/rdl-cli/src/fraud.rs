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
    run::{self, ColdIdleOptions, RunOptions, SuiteOptions},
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
    /// Run a multi-group formal suite with progressive stopping, resume, and per-tier directories.
    Suite(SuiteArgs),
    /// Measure cold-start time and idle memory (T14 methodology) for one or more groups.
    #[command(name = "cold-idle")]
    ColdIdle(ColdIdleArgs),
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
    /// Stop advancing to higher rates once a tier is unsustainable (T37).
    #[arg(long)]
    stop_when_unsustainable: bool,
    /// Skip rate tiers that already have a completed tier.json.
    #[arg(long)]
    resume: bool,
    /// Verify Iceberg lakehouse row counts after check (before teardown).
    #[arg(long)]
    verify_lakehouse: bool,
    /// Optional Step-0 override for RisingWave barrier_interval_ms (tuned groups only).
    #[arg(long)]
    rw_barrier_ms: Option<u64>,
    /// Optional Step-0 override for RisingWave checkpoint_frequency (tuned groups only).
    #[arg(long)]
    rw_checkpoint_freq: Option<u64>,
    #[command(flatten)]
    datasets: DatasetArgs,
}

#[derive(Args)]
struct SuiteArgs {
    /// Comma-separated groups to run in order.
    #[arg(long, value_delimiter = ',')]
    groups: Vec<String>,
    /// Comma-separated workloads (`w1`, `w2`).
    #[arg(long, value_delimiter = ',', default_values_t = vec!["w1".to_owned(), "w2".to_owned()])]
    workloads: Vec<String>,
    /// `synthetic`, `sparkov` or `ibm-aml`.
    #[arg(long, default_value = "synthetic")]
    source: String,
    /// Comma-separated rate tiers (events/s); defaults to the profile's.
    #[arg(long, value_delimiter = ',')]
    rates: Vec<u32>,
    /// Profile name under bench/fraud/profiles or a path to a .toml file.
    #[arg(long, default_value = "rdl-dev3")]
    profile: String,
    /// CPU layout from the profile; defaults to the profile's.
    #[arg(long)]
    layout: Option<String>,
    /// Root output directory (each group/workload/rate gets its own subdirectory).
    #[arg(long)]
    output: PathBuf,
    /// XGBoost JSON model; without it the built-in logistic fallback is used.
    #[arg(long)]
    model: Option<PathBuf>,
    /// Override warmup seconds.
    #[arg(long)]
    warmup: Option<u64>,
    /// Override measurement seconds.
    #[arg(long)]
    duration: Option<u64>,
    /// Stop advancing to higher rates once a tier is unsustainable (default true).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    stop_when_unsustainable: bool,
    /// Skip completed tiers on rerun (default true).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    resume: bool,
    /// Verify Iceberg lakehouse row counts after check (before teardown).
    #[arg(long)]
    verify_lakehouse: bool,
    #[command(flatten)]
    datasets: DatasetArgs,
}

#[derive(Args)]
struct ColdIdleArgs {
    /// Comma-separated groups to measure.
    #[arg(long, value_delimiter = ',')]
    groups: Vec<String>,
    /// Profile name under bench/fraud/profiles or a path to a .toml file.
    #[arg(long, default_value = "rdl-dev3")]
    profile: String,
    /// CPU layout from the profile; defaults to the profile's.
    #[arg(long)]
    layout: Option<String>,
    /// Output directory for cold_idle.json, resources.csv, and fraud_cold_idle.csv.
    #[arg(long)]
    output: PathBuf,
    /// Idle sampling duration in seconds after stack is ready.
    #[arg(long, default_value_t = 60)]
    idle_secs: u64,
    /// Workload mode used when bringing up the stack (`w1` or `w2`).
    #[arg(long, default_value = "w1")]
    workload: String,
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
        FraudCommand::Suite(a) => cmd_suite(root, a),
        FraudCommand::ColdIdle(a) => cmd_cold_idle(root, a),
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
        stop_when_unsustainable: a.stop_when_unsustainable,
        resume: a.resume,
        verify_lakehouse: a.verify_lakehouse,
        rw_barrier_interval_ms: a.rw_barrier_ms,
        rw_checkpoint_frequency: a.rw_checkpoint_freq,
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
            "  rate {:>6}: check {} | offline decisions {} | ref late {} | engine late {} | settle {:?} | sustainable {:?}",
            t.rate,
            t.check,
            t.offline_decisions,
            t.ref_late,
            t.engine_late
                .map_or_else(|| "n/a".into(), |v| v.to_string()),
            t.settle_reason,
            t.sustainable,
        );
        if !t.oom_killed_containers.is_empty() {
            println!("    OOM-KILLED containers: {:?}", t.oom_killed_containers);
        }
        if !t.unsustainable_reasons.is_empty() {
            println!("    unsustainable: {}", t.unsustainable_reasons.join("; "));
        }
        if let Some(restored) = t.flink_restored {
            println!(
                "    flink checkpoints: restored={} completed={:?} failed={:?}",
                restored, t.flink_ckpt_completed, t.flink_ckpt_failed
            );
        }
        if let Some(lh) = &t.lakehouse {
            for tbl in &lh.tables {
                println!(
                    "    lakehouse {}: expected={} actual={:?} files={:?} status={}",
                    tbl.table, tbl.expected_records, tbl.actual_records, tbl.data_files, tbl.status
                );
            }
        }
        if let Some(e) = &t.error {
            println!("    error: {e}");
        }
        for d in t.diffs.iter().chain(&t.offline_diffs) {
            println!("    {d}");
        }
    }
    println!("Results written to: {}", summary.output_dir.display());
    if !a.stop_when_unsustainable && !summary.all_match() {
        bail!("consistency check failed (see tier.json / check.json)");
    }
    if a.stop_when_unsustainable && summary.tiers.iter().any(|t| t.is_sustainable_mismatch()) {
        bail!(
            "STOP RULE #1: sustainable tier had consistency MISMATCH (see tier.json / check.json)"
        );
    }
    Ok(())
}

fn cmd_suite(root: &Path, a: SuiteArgs) -> Result<()> {
    let (profile_path, profile) = load_profile(root, &a.profile)?;
    if a.groups.is_empty() {
        bail!("--groups must specify at least one group");
    }
    let workloads: Vec<WorkloadKind> = a
        .workloads
        .iter()
        .map(|w| WorkloadKind::parse(w))
        .collect::<std::result::Result<_, _>>()?;
    let rates = if a.rates.is_empty() {
        profile.run.rates.clone()
    } else {
        a.rates
    };
    let opts = SuiteOptions {
        repo_root: root.to_path_buf(),
        groups: a.groups,
        workloads,
        source: SourceKind::parse(&a.source)?,
        rates,
        profile_path,
        layout: a.layout,
        output_dir: a.output,
        datasets: a.datasets.paths(),
        model_file: a.model,
        warmup_secs: a.warmup,
        measure_secs: a.duration,
        rdl_exe: std::env::current_exe().context("locate the rdl executable")?,
        stop_when_unsustainable: a.stop_when_unsustainable,
        resume: a.resume,
        verify_lakehouse: a.verify_lakehouse,
    };
    println!(
        "Fraud suite groups={:?} workloads={:?} source={} rates={:?} → {}",
        opts.groups,
        opts.workloads
            .iter()
            .map(|w| w.as_str())
            .collect::<Vec<_>>(),
        opts.source.as_str(),
        opts.rates,
        opts.output_dir.display()
    );
    let progress = runtime()?.block_on(run::run_suite(&opts))?;
    println!("Suite finished ({} tier records):", progress.records.len());
    for rec in &progress.records {
        println!(
            "  {:<18} {:<3} {:>6}: {:<22} check={:<8} offline={:<15} late={} flink_restored={:?}",
            rec.group,
            rec.workload,
            rec.rate,
            rec.status,
            rec.tier.check,
            rec.tier.offline_decisions,
            rec.tier.ref_late,
            rec.tier.flink_restored,
        );
    }
    Ok(())
}

fn cmd_cold_idle(root: &Path, a: ColdIdleArgs) -> Result<()> {
    let (profile_path, _profile) = load_profile(root, &a.profile)?;
    if a.groups.is_empty() {
        bail!("--groups must specify at least one group");
    }
    let workload = WorkloadKind::parse(&a.workload)?;
    let rt = runtime()?;
    for group in &a.groups {
        let opts = ColdIdleOptions {
            repo_root: root.to_path_buf(),
            group: group.clone(),
            profile_path: profile_path.clone(),
            layout: a.layout.clone(),
            output_dir: a.output.clone(),
            idle_secs: a.idle_secs,
            workload,
        };
        let summary = rt.block_on(run::cold_idle(&opts))?;
        let r = &summary.row;
        println!(
            "cold-idle {:<18}: cold_start={:.2}s (up={:.2}s setup={:.2}s) | idle_med total={:.1} MiB (engine={:.1}, lakehouse={:.1}, infra={:.1}) peak={:.1} MiB",
            r.group,
            r.cold_start_ms as f64 / 1000.0,
            r.compose_up_ms as f64 / 1000.0,
            r.setup_ms as f64 / 1000.0,
            r.total_idle_mib_median,
            r.engine_idle_mib_median,
            r.lakehouse_idle_mib_median,
            r.infra_idle_mib_median,
            r.total_idle_mib_peak,
        );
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
