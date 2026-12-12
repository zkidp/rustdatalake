//! `rdl bench fraud run`: for each rate tier — start the group's compose stack, wait for it,
//! create topics, run the group's setup, start the engine / decision service, warm up and
//! measure with the load generator, wait for the store to settle, check, collect resources,
//! and tear everything down (`down -v`).

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use rdl_bench::{
    ResourceSample,
    sampler::{PhaseSamplingHandle, ResourceSampler, discover_containers},
};
use serde::{Deserialize, Serialize};
use tokio::process::{Child, Command};

use crate::{
    FraudError, Result,
    check::{self, CheckOptions, CheckOutcome},
    config::{FraudProfile, GroupConfig, ReadyCheck, StoreKind},
    contract::{TOPIC_DECISIONS, TOPIC_TRANSFER, TOPIC_TXN},
    event::now_ms,
    kafka::{self, Broker},
    load::{LoadOptions, LoadResult, WorkloadKind},
    results::{CheckRow, LatencyRow, RowKey, ThroughputRow, append_csv, read_json, write_json},
    serve::StatsReport,
    source::{DatasetPaths, SourceKind},
    store::AnyStore,
    training,
};

pub const COMPOSE_PROJECT: &str = "rdl-fraud";
/// Host address of the broker's external listener (both Redpanda and Kafka).
pub const BROKER_HOST: &str = "127.0.0.1:19092";
/// In-network address engines use (`broker` alias on the compose network).
pub const BROKER_INTERNAL: &str = "broker:29092";

/// T37 sustainability thresholds (docs/tasks/T37-fraud-formal.md).
pub const W1_LATENCY_P99_LIMIT_MS: f64 = 100.0;
pub const W1_FRESHNESS_P99_LIMIT_MS: f64 = 2_000.0;
pub const W2_ALERT_P99_LIMIT_MS: f64 = 10_000.0;
pub const MIN_ACHIEVED_RATE_RATIO: f64 = 0.99;
pub const MAX_SETTLE_SECS: f64 = 30.0;

#[derive(Clone, Debug)]
pub struct RunOptions {
    pub repo_root: PathBuf,
    pub group: String,
    pub workload: WorkloadKind,
    pub source: SourceKind,
    pub rates: Vec<u32>,
    pub profile_path: PathBuf,
    pub layout: Option<String>,
    pub output_dir: PathBuf,
    pub datasets: DatasetPaths,
    pub model_file: Option<PathBuf>,
    pub warmup_secs: Option<u64>,
    pub measure_secs: Option<u64>,
    /// Path of the `rdl` binary used to spawn the service, engine and load generator.
    pub rdl_exe: PathBuf,
    /// Stop advancing to higher rate tiers once a tier fails the T37 sustainability criteria.
    pub stop_when_unsustainable: bool,
    /// Skip rate tiers whose `tier.json` already exists without errors.
    pub resume: bool,
    /// Verify Iceberg lakehouse row counts after check (before `down -v`).
    pub verify_lakehouse: bool,
    /// Optional Step-0 override for RisingWave `RW_BARRIER_INTERVAL_MS`.
    pub rw_barrier_interval_ms: Option<u64>,
    /// Optional Step-0 override for RisingWave `RW_CHECKPOINT_FREQUENCY`.
    pub rw_checkpoint_frequency: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LakehouseTableCheck {
    pub table: String,
    pub expected_records: u64,
    pub actual_records: Option<u64>,
    pub data_files: Option<u64>,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct LakehouseCheck {
    pub wait_secs: f64,
    pub tables: Vec<LakehouseTableCheck>,
}

#[derive(Clone, Debug, Serialize)]
pub struct FraudManifest {
    /// Always `"fraud"`; `rdl bench report` uses it to recognise the directory.
    pub kind: String,
    pub created_ms: i64,
    pub git_commit: String,
    pub git_dirty: Option<bool>,
    pub machine: rdl_bench::MachineInfo,
    pub group: GroupConfig,
    pub workload: String,
    pub source: String,
    pub rates: Vec<u32>,
    pub layout: String,
    pub stack_cpus: String,
    pub load_cpus: String,
    pub taskset: bool,
    pub profile: FraudProfile,
    pub model: String,
    pub images: Vec<String>,
    pub sampler: String,
    pub tiers: Vec<TierSummary>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sustainability {
    pub sustainable: bool,
    pub reasons: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TierSummary {
    pub rate: u32,
    pub check: String,
    pub offline_decisions: String,
    pub ref_late: u64,
    pub engine_late: Option<i64>,
    pub diffs: Vec<String>,
    pub offline_diffs: Vec<String>,
    pub error: Option<String>,
    #[serde(default)]
    pub sustainable: Option<bool>,
    #[serde(default)]
    pub unsustainable_reasons: Vec<String>,
    #[serde(default)]
    pub flink_restored: Option<u64>,
    #[serde(default)]
    pub flink_ckpt_completed: Option<u64>,
    #[serde(default)]
    pub flink_ckpt_failed: Option<u64>,
    #[serde(default)]
    pub lakehouse: Option<LakehouseCheck>,
    #[serde(default)]
    pub settle_reason: Option<check::SettleReason>,
    #[serde(default)]
    pub settle_last_change_secs: Option<f64>,
    #[serde(default)]
    pub oom_killed_containers: Vec<String>,
}

impl TierSummary {
    /// True when a sustainable tier has a genuine consistency mismatch (not caused by late events).
    pub fn is_sustainable_mismatch(&self) -> bool {
        if self.sustainable != Some(true) || self.error.is_some() || self.ref_late > 0 {
            return false;
        }
        self.check == "MISMATCH" || self.offline_decisions.starts_with("MISMATCH")
    }
}

/// Evaluate T37 sustainability criteria for a completed tier.
pub fn evaluate_sustainability(
    workload: WorkloadKind,
    rate: u32,
    load: &LoadResult,
    settle_secs: f64,
) -> Sustainability {
    let mut reasons = Vec::new();
    let min_rate = f64::from(rate) * MIN_ACHIEVED_RATE_RATIO;
    let achieved = load.achieved_rate();
    if achieved < min_rate {
        reasons.push(format!(
            "achieved_rate {achieved:.1}/s < 99% of {rate} ({min_rate:.1}/s)"
        ));
    }
    if settle_secs > MAX_SETTLE_SECS {
        reasons.push(format!(
            "settle_secs {settle_secs:.1}s > {MAX_SETTLE_SECS:.0}s"
        ));
    }
    match workload {
        WorkloadKind::W1 => {
            match load.latency.iter().find(|r| r.stage == "client") {
                Some(c) if c.count > 0 => {
                    if c.p99_ms > W1_LATENCY_P99_LIMIT_MS {
                        reasons.push(format!(
                            "decision p99 {:.2} ms > {:.0} ms",
                            c.p99_ms, W1_LATENCY_P99_LIMIT_MS
                        ));
                    }
                }
                _ => reasons.push("no client decision latency samples".into()),
            }
            match &load.freshness {
                Some(f) if f.probes > 0 => {
                    if f.p99_ms > W1_FRESHNESS_P99_LIMIT_MS {
                        reasons.push(format!(
                            "freshness p99 {:.1} ms > {:.0} ms",
                            f.p99_ms, W1_FRESHNESS_P99_LIMIT_MS
                        ));
                    }
                }
                _ => reasons.push("no freshness probe samples".into()),
            }
        }
        WorkloadKind::W2 => {
            let mut total_alerts = 0u64;
            for a in &load.alerts {
                total_alerts += a.alerts;
                if a.alerts > 0 && a.p99_ms > W2_ALERT_P99_LIMIT_MS {
                    reasons.push(format!(
                        "alert {} p99 {:.1} ms > {:.0} ms",
                        a.rule, a.p99_ms, W2_ALERT_P99_LIMIT_MS
                    ));
                }
            }
            let measure_ms = load.measure_end_ms.saturating_sub(load.measure_start_ms);
            if total_alerts == 0 && measure_ms >= 60_000 {
                reasons.push("no alerts observed during measurement/drain window".into());
            }
        }
    }
    Sustainability {
        sustainable: reasons.is_empty(),
        reasons,
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RunSummary {
    pub output_dir: PathBuf,
    pub tiers: Vec<TierSummary>,
}

impl RunSummary {
    pub fn all_match(&self) -> bool {
        self.tiers.iter().all(|t| {
            t.error.is_none()
                && t.check == "MATCH"
                && (t.offline_decisions == "skipped" || t.offline_decisions.starts_with("MATCH"))
        })
    }
}

fn has_taskset() -> bool {
    std::process::Command::new("taskset")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Build a command, prefixed with `taskset -c <cpus>` when available.
fn pinned(exe: &Path, cpus: &str, use_taskset: bool) -> Command {
    if use_taskset && !cpus.is_empty() {
        let mut c = Command::new("taskset");
        c.arg("-c").arg(cpus).arg(exe);
        c
    } else {
        Command::new(exe)
    }
}

async fn run_checked(mut cmd: Command, what: &str) -> Result<String> {
    let out = cmd
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|e| FraudError::Command {
            command: what.into(),
            message: e.to_string(),
        })?;
    if !out.status.success() {
        return Err(FraudError::Command {
            command: what.into(),
            message: format!(
                "exit {:?}: {}{}",
                out.status.code(),
                String::from_utf8_lossy(&out.stdout).trim(),
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        });
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

struct Stack<'a> {
    repo_root: &'a Path,
    group: &'a GroupConfig,
    group_dir: &'a Path,
    env: BTreeMap<String, String>,
}

impl<'a> Stack<'a> {
    fn with_metrics_dir(&self, tier_dir: &Path) -> Self {
        let mut env = self.env.clone();
        let abs = tier_dir
            .canonicalize()
            .unwrap_or_else(|_| tier_dir.to_path_buf());
        let dir_str = abs.to_string_lossy().into_owned();
        if std::env::var_os("RDL_FRAUD_FLINK_METRICS_DIR").is_none() {
            env.insert("RDL_FRAUD_FLINK_METRICS_DIR".into(), dir_str.clone());
        }
        if std::env::var_os("RDL_SPARK_METRICS_DIR").is_none() {
            env.insert("RDL_SPARK_METRICS_DIR".into(), dir_str);
        }
        Self {
            repo_root: self.repo_root,
            group: self.group,
            group_dir: self.group_dir,
            env,
        }
    }

    fn compose(&self) -> Command {
        let mut c = Command::new("docker");
        c.arg("compose")
            .arg("-p")
            .arg(COMPOSE_PROJECT)
            .arg("-f")
            .arg(
                self.repo_root
                    .join("bench")
                    .join("fraud")
                    .join("compose.yaml"),
            );
        if let Some(f) = &self.group.compose {
            c.arg("-f").arg(self.group_dir.join(f));
        }
        c.arg("--profile").arg(self.group.broker.service());
        if self.group.feature_store == StoreKind::Redis {
            c.arg("--profile").arg("redis");
        }
        c.envs(&self.env);
        c
    }

    async fn up(&self) -> Result<()> {
        let mut c = self.compose();
        c.args(["up", "-d", "--wait", "--wait-timeout"])
            .arg(self.group.ready_timeout_secs.to_string());
        if !self.group.services.is_empty() || self.group.compose.is_none() {
            c.arg(self.group.broker.service());
            if self.group.feature_store == StoreKind::Redis {
                c.arg("redis");
            }
            c.args(&self.group.services);
        }
        run_checked(c, "docker compose up").await.map(|_| ())
    }

    async fn down(&self) -> Result<()> {
        let mut c = self.compose();
        c.args(["down", "-v", "--remove-orphans", "--timeout", "30"]);
        run_checked(c, "docker compose down -v").await.map(|_| ())
    }

    async fn images(&self) -> Vec<String> {
        let mut c = self.compose();
        c.args(["config", "--images"]);
        run_checked(c, "docker compose config --images")
            .await
            .map(|s| s.lines().map(str::to_owned).collect())
            .unwrap_or_default()
    }

    async fn wait_ready(&self) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(self.group.ready_timeout_secs);
        for check in &self.group.ready {
            loop {
                let ok = match check {
                    ReadyCheck::Tcp { address } => {
                        tokio::net::TcpStream::connect(address).await.is_ok()
                    }
                    ReadyCheck::Http { url } => reqwest::get(url)
                        .await
                        .is_ok_and(|r| r.status().is_success()),
                    ReadyCheck::Command { argv } => match argv.split_first() {
                        Some((p, args)) => {
                            let mut c = Command::new(p);
                            c.args(args).current_dir(self.group_dir).envs(&self.env);
                            c.stdout(Stdio::null()).stderr(Stdio::null());
                            c.status().await.is_ok_and(|s| s.success())
                        }
                        None => true,
                    },
                };
                if ok {
                    break;
                }
                if Instant::now() >= deadline {
                    return Err(FraudError::Config(format!(
                        "readiness check {check:?} timed out"
                    )));
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        Ok(())
    }

    async fn setup(&self) -> Result<()> {
        for argv in &self.group.setup {
            let Some((p, args)) = argv.split_first() else {
                continue;
            };
            let mut c = Command::new(p);
            c.args(args).current_dir(self.group_dir).envs(&self.env);
            run_checked(c, &argv.join(" ")).await?;
        }
        Ok(())
    }
}

/// Resident set and CPU of host processes (decision service, load generator, ref engine).
struct ProcSampler {
    procs: Vec<(String, u32)>,
    clk_tck: u64,
}

impl ProcSampler {
    fn sample(&self, group: &str, scale: &str) -> Vec<ResourceSample> {
        let ts = chrono::Utc::now()
            .format("%Y-%m-%dT%H:%M:%S%.3fZ")
            .to_string();
        let mut out = Vec::new();
        for (name, pid) in &self.procs {
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
            let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
            // Fields after the parenthesised command name; utime/stime are fields 14/15.
            let Some(rest) = stat.rsplit_once(')').map(|(_, r)| r) else {
                continue;
            };
            let f: Vec<&str> = rest.split_whitespace().collect();
            let ticks = f.get(11).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)
                + f.get(12).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
            let rss_kb = status
                .lines()
                .find_map(|l| l.strip_prefix("VmRSS:"))
                .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
                .unwrap_or(0);
            out.push(ResourceSample {
                stack: group.into(),
                scale: scale.into(),
                phase: "run".into(),
                ts: ts.clone(),
                container: format!("proc:{name}"),
                mem_bytes: rss_kb * 1024,
                cpu_usec: ticks * 1_000_000 / self.clk_tck.max(1),
            });
        }
        out
    }
}

fn clk_tck() -> u64 {
    std::process::Command::new("getconf")
        .arg("CLK_TCK")
        .output()
        .ok()
        .and_then(|o| String::from_utf8_lossy(&o.stdout).trim().parse().ok())
        .unwrap_or(100)
}

/// Label each sample warmup / measure / drain by its timestamp.
fn label_phases(samples: &mut [ResourceSample], measure_start_ms: i64, measure_end_ms: i64) {
    for s in samples {
        let t = chrono::DateTime::parse_from_rfc3339(&s.ts).map_or(0, |d| d.timestamp_millis());
        s.phase = if t < measure_start_ms {
            "warmup"
        } else if t <= measure_end_ms {
            "measure"
        } else {
            "drain"
        }
        .into();
    }
}

async fn wait_http_ok(url: &str, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        if reqwest::get(url)
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(FraudError::Http(format!(
                "{url} not ready after {timeout:?}"
            )));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn stop_child(child: &mut Child, name: &str) {
    if let Err(e) = child.start_kill() {
        tracing::debug!(error = %e, "{name} already exited");
    }
    let _ = tokio::time::timeout(Duration::from_secs(10), child.wait()).await;
}

fn env_u64_override(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok())
}

fn build_stack_env(
    profile: &FraudProfile,
    layout: &crate::config::CpuLayout,
    group: &GroupConfig,
    workload: WorkloadKind,
    rw_barrier_override: Option<u64>,
    rw_ckpt_override: Option<u64>,
) -> (BTreeMap<String, String>, GroupConfig) {
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    env.insert("RDL_FRAUD_STACK_CPUS".into(), layout.stack.clone());
    env.insert("RDL_FRAUD_LOAD_CPUS".into(), layout.load.clone());
    for (k, v) in &profile.memory {
        env.insert(format!("RDL_FRAUD_MEM_{}", k.to_uppercase()), v.clone());
    }
    env.insert("RDL_FRAUD_WORKLOAD".into(), workload.as_str().into());
    env.insert("RDL_FRAUD_BROKER".into(), BROKER_INTERNAL.into());
    env.insert(
        "RDL_FRAUD_FAN_IN_MIN_SENDERS".into(),
        profile.w2.fan_in_min_senders.to_string(),
    );
    env.insert(
        "RDL_FRAUD_FAN_OUT_MIN_RECEIVERS".into(),
        profile.w2.fan_out_min_receivers.to_string(),
    );
    env.insert(
        "RDL_FRAUD_STRUCTURING_MIN_CENTS".into(),
        profile.w2.structuring_min_cents.to_string(),
    );
    env.insert(
        "RDL_FRAUD_STRUCTURING_MAX_CENTS".into(),
        profile.w2.structuring_max_cents.to_string(),
    );
    env.insert(
        "RDL_FRAUD_STRUCTURING_MIN_COUNT".into(),
        profile.w2.structuring_min_count.to_string(),
    );
    env.extend(group.env.clone());

    let mut effective_group = group.clone();
    if matches!(group.name.as_str(), "r-direct-tuned" | "r-redis") {
        let barrier = rw_barrier_override
            .or_else(|| env_u64_override("RDL_FRAUD_RW_BARRIER_INTERVAL_MS"))
            .or(profile.risingwave.tuned.barrier_interval_ms);
        if let Some(v) = barrier {
            env.insert("RW_BARRIER_INTERVAL_MS".into(), v.to_string());
            effective_group
                .env
                .insert("RW_BARRIER_INTERVAL_MS".into(), v.to_string());
        }
        let ckpt = rw_ckpt_override
            .or_else(|| env_u64_override("RDL_FRAUD_RW_CHECKPOINT_FREQUENCY"))
            .or(profile.risingwave.tuned.checkpoint_frequency);
        if let Some(v) = ckpt {
            env.insert("RW_CHECKPOINT_FREQUENCY".into(), v.to_string());
            effective_group
                .env
                .insert("RW_CHECKPOINT_FREQUENCY".into(), v.to_string());
        }
    }
    (env, effective_group)
}

pub async fn run(o: &RunOptions) -> Result<RunSummary> {
    let profile = FraudProfile::load(&o.profile_path)?;
    let layout_name = o
        .layout
        .clone()
        .unwrap_or_else(|| profile.default_layout.clone());
    let layout = profile.layout(Some(&layout_name))?.clone();
    let (group, group_dir) = GroupConfig::load(&o.repo_root, &o.group)?;
    if !group.workloads.iter().any(|w| w == o.workload.as_str()) {
        return Err(FraudError::Config(format!(
            "group {} does not implement workload {}",
            group.name,
            o.workload.as_str()
        )));
    }
    std::fs::create_dir_all(&o.output_dir).map_err(|e| FraudError::io(&o.output_dir, e))?;
    let use_taskset = has_taskset();
    if !use_taskset {
        tracing::warn!("taskset not available: processes are not pinned to CPUs");
    }

    let (env, effective_group) = build_stack_env(
        &profile,
        &layout,
        &group,
        o.workload,
        o.rw_barrier_interval_ms,
        o.rw_checkpoint_frequency,
    );
    let stack = Stack {
        repo_root: &o.repo_root,
        group: &effective_group,
        group_dir: &group_dir,
        env,
    };

    // Long-term profiles (W1) are computed once per run from the source's history.
    let profiles_file = o.output_dir.join("profiles.csv");
    if o.workload == WorkloadKind::W1 && !(o.resume && profiles_file.is_file()) {
        let p = training::profiles_for(o.source, &profile.synthetic, &o.datasets)?;
        p.save(&profiles_file)?;
        tracing::info!(accounts = p.len(), "long-term profiles written");
    }

    let mut summary = RunSummary {
        output_dir: o.output_dir.clone(),
        tiers: Vec::new(),
    };
    let mut all_samples = Vec::new();
    let mut sampler_kind = String::from("none");
    for &rate in &o.rates {
        let tier_dir = o.output_dir.join(format!(
            "{}_{}_{}_{rate}",
            effective_group.name,
            o.workload.as_str(),
            o.source.as_str()
        ));
        std::fs::create_dir_all(&tier_dir).map_err(|e| FraudError::io(&tier_dir, e))?;

        let tier_json_path = tier_dir.join("tier.json");
        if o.resume
            && tier_json_path.is_file()
            && let Ok(existing) = read_json::<TierSummary>(&tier_json_path)
            && existing.error.is_none()
        {
            tracing::info!(
                group = %effective_group.name,
                workload = o.workload.as_str(),
                rate,
                check = %existing.check,
                sustainable = ?existing.sustainable,
                "resuming: skipping already completed tier"
            );
            let stop_here = o.stop_when_unsustainable && existing.sustainable == Some(false);
            summary.tiers.push(existing);
            if stop_here {
                break;
            }
            continue;
        }

        let tier_stack = stack.with_metrics_dir(&tier_dir);
        let ctx = TierCtx {
            o,
            profile: &profile,
            stack: &tier_stack,
            layout_stack: &layout.stack,
            layout_load: &layout.load,
            use_taskset,
            profiles_file: &profiles_file,
            rate,
            tier_dir: &tier_dir,
        };
        let samples = Arc::new(Mutex::new(Vec::new()));
        let outcome = run_tier(&ctx, samples.clone(), &mut sampler_kind).await;
        // Always tear down, whatever happened.
        if let Err(e) = tier_stack.down().await {
            tracing::warn!(error = %e, "compose down failed");
        }
        let mut tier_samples = samples.lock().map(|s| s.clone()).unwrap_or_default();
        let tier = match outcome {
            Ok((t, load)) => {
                label_phases(
                    &mut tier_samples,
                    load.measure_start_ms,
                    load.measure_end_ms,
                );
                t
            }
            Err(e) => TierSummary {
                rate,
                check: "ERROR".into(),
                offline_decisions: "skipped".into(),
                error: Some(e.to_string()),
                sustainable: Some(false),
                unsustainable_reasons: vec![format!("tier failed: {e}")],
                ..TierSummary::default()
            },
        };
        rdl_bench::write_resources_csv(&tier_dir.join("resources.csv"), &tier_samples)?;
        all_samples.extend(tier_samples);
        write_json(&tier_json_path, &tier)?;
        let stop_here = o.stop_when_unsustainable
            && (tier.error.is_some()
                || tier.sustainable == Some(false)
                || tier.is_sustainable_mismatch());
        summary.tiers.push(tier);
        if stop_here {
            break;
        }
    }
    if !all_samples.is_empty() || !o.output_dir.join("resources.csv").is_file() {
        rdl_bench::write_resources_csv(&o.output_dir.join("resources.csv"), &all_samples)?;
    }

    let images = stack.images().await;
    let (git_commit, git_dirty) = rdl_bench::manifest::collect_git_info(&o.repo_root);
    let manifest = FraudManifest {
        kind: "fraud".into(),
        created_ms: now_ms(),
        git_commit,
        git_dirty,
        machine: rdl_bench::manifest::collect_machine_info(),
        group: effective_group,
        workload: o.workload.as_str().into(),
        source: o.source.as_str().into(),
        rates: o.rates.clone(),
        layout: layout_name,
        stack_cpus: layout.stack.clone(),
        load_cpus: layout.load.clone(),
        taskset: use_taskset,
        profile: profile.clone(),
        model: o
            .model_file
            .as_ref()
            .map_or_else(|| "logistic-fallback".into(), |p| p.display().to_string()),
        images,
        sampler: sampler_kind,
        tiers: summary.tiers.clone(),
    };
    write_json(&o.output_dir.join("manifest.json"), &manifest)?;
    Ok(summary)
}

struct TierCtx<'a> {
    o: &'a RunOptions,
    profile: &'a FraudProfile,
    stack: &'a Stack<'a>,
    layout_stack: &'a str,
    layout_load: &'a str,
    use_taskset: bool,
    profiles_file: &'a Path,
    rate: u32,
    tier_dir: &'a Path,
}

async fn run_tier(
    c: &TierCtx<'_>,
    samples: Arc<Mutex<Vec<ResourceSample>>>,
    sampler_kind: &mut String,
) -> Result<(TierSummary, LoadResult)> {
    let o = c.o;
    let group = c.stack.group;
    let key = RowKey {
        group: group.name.clone(),
        workload: o.workload.as_str().into(),
        source: o.source.as_str().into(),
        rate: c.rate,
    };
    tracing::info!(group = %group.name, rate = c.rate, "starting stack");
    // Clean slate: a previous run may have left the project behind.
    let _ = c.stack.down().await;
    c.stack.up().await?;
    let broker = Broker::connect_with_wait(BROKER_HOST, Duration::from_secs(120)).await?;
    broker.ensure_topics().await?;
    c.stack.wait_ready().await?;
    c.stack.setup().await?;
    let store_url = group.store_url();
    let profile_arg = o.profile_path.display().to_string();

    let mut children: Vec<(String, Child)> = Vec::new();
    let result = async {
        if group.builtin_engine.as_deref() == Some("ref") {
            if group.feature_store != StoreKind::Redis {
                return Err(FraudError::Config(
                    "the ref engine needs feature_store = \"redis\"".into(),
                ));
            }
            let mut cmd = pinned(&o.rdl_exe, c.layout_stack, c.use_taskset);
            cmd.args([
                "bench",
                "fraud",
                "ref-engine",
                "--broker",
                BROKER_HOST,
                "--redis",
                &store_url,
                "--profile",
                &profile_arg,
            ]);
            cmd.kill_on_drop(true).stdin(Stdio::null());
            let child = cmd.spawn().map_err(|e| FraudError::Command {
                command: "ref-engine".into(),
                message: e.to_string(),
            })?;
            children.push(("ref-engine".into(), child));
        }
        let serve_url = format!("http://127.0.0.1:{}", c.profile.run.serve_port);
        if o.workload == WorkloadKind::W1 {
            let mut cmd = pinned(&o.rdl_exe, c.layout_load, c.use_taskset);
            cmd.args(["bench", "fraud", "serve"])
                .arg("--listen")
                .arg(format!("127.0.0.1:{}", c.profile.run.serve_port))
                .args([
                    "--feature-store",
                    &store_url,
                    "--broker",
                    BROKER_HOST,
                    "--profile",
                    &profile_arg,
                ])
                .arg("--profiles-file")
                .arg(c.profiles_file)
                .arg("--results-dir")
                .arg(c.tier_dir);
            if let Some(m) = &o.model_file {
                cmd.arg("--model").arg(m);
            }
            cmd.kill_on_drop(true).stdin(Stdio::null());
            let child = cmd.spawn().map_err(|e| FraudError::Command {
                command: "serve".into(),
                message: e.to_string(),
            })?;
            children.push(("serve".into(), child));
            wait_http_ok(&format!("{serve_url}/health"), Duration::from_secs(60)).await?;
        }

        // Resource sampling: every container of the compose project plus host processes.
        let (kind, targets) = discover_containers(COMPOSE_PROJECT)?;
        inspect_risingwave_compute_startup(&targets, c.tier_dir).await?;
        let rustfs_cgroup = targets
            .iter()
            .find(|t| t.service == "rustfs")
            .and_then(|t| t.cgroup_dir.clone());
        let rw_compute_id = targets
            .iter()
            .find(|t| t.service == "risingwave-compute")
            .map(|t| t.container_id.clone());
        *sampler_kind = kind.as_str().into();
        let handle = PhaseSamplingHandle::start_labeled(
            ResourceSampler::new(kind, targets),
            group.name.clone(),
            c.rate.to_string(),
            "run".into(),
            Duration::from_secs(1),
        );

        let load_opts = LoadOptions {
            group: group.name.clone(),
            workload: o.workload,
            source: o.source,
            rate: c.rate,
            warmup_secs: o.warmup_secs.unwrap_or(c.profile.run.warmup_secs),
            measure_secs: o.measure_secs.unwrap_or(c.profile.run.measure_secs),
            target: serve_url.clone(),
            broker: BROKER_HOST.into(),
            feature_store: store_url.clone(),
            results_dir: c.tier_dir.to_path_buf(),
            synthetic: c.profile.synthetic.clone(),
            datasets: o.datasets.clone(),
            probe_accounts: c.profile.probe.accounts,
            probe_interval_ms: c.profile.probe.interval_ms,
            probe_poll_ms: c.profile.probe.poll_ms,
            probe_timeout_ms: c.profile.probe.timeout_ms,
            request_timeout_ms: c.profile.run.request_timeout_ms,
            alert_drain_secs: c.profile.run.alert_drain_secs,
        };
        let opts_file = c.tier_dir.join("load_options.json");
        write_json(&opts_file, &load_opts)?;
        let mut cmd = pinned(&o.rdl_exe, c.layout_load, c.use_taskset);
        cmd.args(["bench", "fraud", "load", "--options-file"])
            .arg(&opts_file);
        cmd.kill_on_drop(true).stdin(Stdio::null());
        let mut load_child = cmd.spawn().map_err(|e| FraudError::Command {
            command: "load".into(),
            message: e.to_string(),
        })?;

        let mut procs: Vec<(String, u32)> = children
            .iter()
            .filter_map(|(n, ch)| ch.id().map(|p| (n.clone(), p)))
            .collect();
        if let Some(p) = load_child.id() {
            procs.push(("load".into(), p));
        }
        let ps = ProcSampler {
            procs,
            clk_tck: clk_tck(),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let stop_notify = Arc::new(tokio::sync::Notify::new());
        let extra_started = Instant::now();
        let rustfs_task = rustfs_cgroup.map(|cg_dir| {
            let stop_n = stop_notify.clone();
            let csv_path = c.tier_dir.join("rustfs_cgroup.csv");
            tokio::spawn(async move {
                sample_rustfs_cgroup_loop(&cg_dir, &csv_path, extra_started, stop_n).await;
            })
        });
        let rw_prom_url = match rw_compute_id {
            Some(cid) => inspect_container_ip(&cid)
                .await
                .map(|ip| format!("http://{ip}:1222/metrics")),
            None => None,
        };
        let rw_prom_task = rw_prom_url.map(|url| {
            let stop_n = stop_notify.clone();
            let prom_dir = c.tier_dir.join("rw_prom");
            tokio::spawn(async move {
                scrape_rw_prom_loop(&url, &prom_dir, extra_started, stop_n).await;
            })
        });
        let proc_task = {
            let (stop, samples, gname, rate) = (
                stop.clone(),
                samples.clone(),
                group.name.clone(),
                c.rate.to_string(),
            );
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) {
                    let batch = ps.sample(&gname, &rate);
                    if let Ok(mut s) = samples.lock() {
                        s.extend(batch);
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            })
        };

        let status = load_child.wait().await.map_err(|e| FraudError::Command {
            command: "load".into(),
            message: e.to_string(),
        })?;
        if !status.success() {
            return Err(FraudError::Command {
                command: "load".into(),
                message: format!("exit {:?}", status.code()),
            });
        }
        let load: LoadResult = read_json(&c.tier_dir.join("load_result.json"))?;

        // Decision-service stage histograms (measurement window only).
        let mut latency = load.latency.clone();
        if o.workload == WorkloadKind::W1 {
            let tag = crate::load::tag(&load_opts);
            let report: StatsReport = reqwest::Client::new()
                .post(format!("{serve_url}/admin/dump?prefix={tag}"))
                .send()
                .await?
                .json()
                .await?;
            for (stage, p) in &report.stages {
                latency.push(LatencyRow::new(&key, stage, p, report.errors));
            }
        }

        // Every decided transaction must be in Kafka before the store can be judged settled.
        if o.workload == WorkloadKind::W1 {
            let pending: u64 = reqwest::Client::new()
                .post(format!("{serve_url}/admin/flush"))
                .send()
                .await?
                .json()
                .await?;
            if pending > 0 {
                return Err(FraudError::Kafka(format!(
                    "decision service still has {pending} unacknowledged records after 60 s"
                )));
            }
        }

        // Settle against reference state (T37 2026-12-11), then check.
        let store = AnyStore::connect(&store_url, 2).await?;
        let check_opts = CheckOptions {
            group: group.name.clone(),
            source: o.source.as_str().into(),
            rate: c.rate,
            workload: o.workload,
            broker: BROKER_HOST.into(),
            feature_store: store_url.clone(),
            thresholds: c.profile.w2,
            rules: c.profile.w1,
            profiles_file: (o.workload == WorkloadKind::W1).then(|| c.profiles_file.to_path_buf()),
            model_file: o.model_file.clone(),
            serve_url: (o.workload == WorkloadKind::W1).then(|| serve_url.clone()),
            offline_decisions: c.profile.run.offline_decisions,
        };
        write_json(&c.tier_dir.join("check_options.json"), &check_opts)?;
        let (reference, txns) =
            check::reference_from_topics(&broker, o.workload, c.profile.w2).await?;
        let (settle_out, final_export, final_alerts) = check::wait_settled_against_ref(
            &check_opts,
            &reference,
            &store,
            &broker,
            Duration::from_secs(check::DEFAULT_STALL_SECS),
            Duration::from_secs(c.profile.run.settle_timeout_secs),
        )
        .await?;
        write_json(&c.tier_dir.join("settle_trace.json"), &settle_out)?;
        let settle_secs = settle_out.settle_secs;
        let outcome: CheckOutcome = check::run_with_snapshot(
            &check_opts,
            &reference,
            &txns,
            &final_export,
            &final_alerts,
            &store,
        )
        .await?;
        write_json(&c.tier_dir.join("check.json"), &outcome)?;

        stop.store(true, Ordering::SeqCst);
        stop_notify.notify_waiters();
        let _ = proc_task.await;
        if let Some(t) = rustfs_task {
            let _ = t.await;
        }
        if let Some(t) = rw_prom_task {
            let _ = t.await;
        }
        let container_samples = handle.stop().await;
        if let Ok(mut s) = samples.lock() {
            s.extend(container_samples);
        }

        // Record container exit / OOM status before teardown for diagnostics.
        let oom_killed_containers = inspect_containers_end(c.tier_dir).await;

        // Capture Flink checkpoint restoration counts while metrics are flushed.
        let flink_metrics_dir = c
            .stack
            .env
            .get("RDL_FRAUD_FLINK_METRICS_DIR")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("RDL_FRAUD_FLINK_METRICS_DIR").map(PathBuf::from))
            .unwrap_or_else(|| c.tier_dir.to_path_buf());
        let (flink_restored, flink_ckpt_completed, flink_ckpt_failed) =
            read_flink_checkpoint_counts(&flink_metrics_dir);

        // Optional Step-3 lakehouse verification (runs after resource sampling stops, before down).
        let lakehouse = if o.verify_lakehouse {
            let lh = verify_lakehouse(&group.name, o.workload, &broker, c.stack).await;
            let _ = write_json(&c.tier_dir.join("lakehouse_check.json"), &lh);
            Some(lh)
        } else {
            None
        };

        let (check_status, sust) = match settle_out.reason {
            check::SettleReason::Backlog => {
                let mut s = evaluate_sustainability(o.workload, c.rate, &load, settle_secs);
                s.sustainable = false;
                s.reasons.push(format!(
                    "backlog: store still changing at settle timeout ({settle_secs:.1}s)"
                ));
                ("BACKLOG".to_owned(), s)
            }
            check::SettleReason::Stalled => {
                // Use last_change_secs so the 60 s stall wait does not mask a genuine sustainable MISMATCH.
                let s =
                    evaluate_sustainability(o.workload, c.rate, &load, settle_out.last_change_secs);
                (outcome.status().to_owned(), s)
            }
            check::SettleReason::Matched => {
                let s = evaluate_sustainability(o.workload, c.rate, &load, settle_secs);
                (outcome.status().to_owned(), s)
            }
        };

        // Tables.
        let out = &o.output_dir;
        append_csv(&out.join("fraud_latency.csv"), &latency)?;
        if let Some(f) = &load.freshness {
            append_csv(&out.join("fraud_freshness.csv"), std::slice::from_ref(f))?;
        }
        append_csv(&out.join("fraud_detection.csv"), &load.detection)?;
        if !load.alerts.is_empty() {
            append_csv(&out.join("fraud_alerts.csv"), &load.alerts)?;
        }
        append_csv(&out.join("fraud_check.csv"), &outcome.rows)?;
        let tp = ThroughputRow {
            group: key.group.clone(),
            workload: key.workload.clone(),
            source: key.source.clone(),
            rate: c.rate,
            measure_secs: (load.measure_end_ms - load.measure_start_ms) as f64 / 1000.0,
            sent: load.sent,
            completed: load.completed,
            errors: load.errors,
            achieved_rate: load.achieved_rate(),
            ref_late: outcome.ref_late,
            engine_late: outcome.engine_late,
            settle_secs,
            check: check_status.clone(),
            offline_decisions: outcome.offline_status(),
        };
        append_csv(&out.join("fraud_throughput.csv"), &[tp])?;
        Ok((
            TierSummary {
                rate: c.rate,
                check: check_status,
                offline_decisions: outcome.offline_status(),
                ref_late: outcome.ref_late,
                engine_late: outcome.engine_late,
                diffs: outcome.diffs.clone(),
                offline_diffs: outcome.offline_diffs.clone(),
                error: None,
                sustainable: Some(sust.sustainable),
                unsustainable_reasons: sust.reasons,
                flink_restored,
                flink_ckpt_completed,
                flink_ckpt_failed,
                lakehouse,
                settle_reason: Some(settle_out.reason),
                settle_last_change_secs: Some(settle_out.last_change_secs),
                oom_killed_containers,
            },
            load,
        ))
    }
    .await;

    // Stop the service (lets it flush its producers) and the engine.
    if o.workload == WorkloadKind::W1 {
        let url = format!(
            "http://127.0.0.1:{}/admin/shutdown",
            c.profile.run.serve_port
        );
        let _ = reqwest::Client::new().post(url).send().await;
    }
    for (name, child) in &mut children {
        if name == "serve" {
            let _ = tokio::time::timeout(Duration::from_secs(10), child.wait()).await;
        }
        stop_child(child, name).await;
    }
    result
}

/// Capture `risingwave-compute` startup logs into `rw_compute_startup.log` and abort if
/// RisingWave rejected any configured memory/cache settings (T37 Revision 3).
async fn inspect_risingwave_compute_startup(
    targets: &[rdl_bench::sampler::ContainerTarget],
    tier_dir: &Path,
) -> Result<()> {
    let Some(rw) = targets.iter().find(|t| t.service == "risingwave-compute") else {
        return Ok(());
    };
    let out = Command::new("docker")
        .args(["logs", &rw.container_id])
        .output()
        .await
        .map_err(|e| FraudError::Command {
            command: "docker logs risingwave-compute".into(),
            message: e.to_string(),
        })?;
    let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
    if !out.stderr.is_empty() {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(&String::from_utf8_lossy(&out.stderr));
    }
    let _ = std::fs::write(tier_dir.join("rw_compute_startup.log"), &text);
    if has_ignored_risingwave_configs(&text) {
        return Err(FraudError::Config(
            "risingwave-compute logged \"These configs will be ignored\"; voiding run per Revision 3"
                .into(),
        ));
    }
    Ok(())
}

fn has_ignored_risingwave_configs(logs: &str) -> bool {
    logs.contains("These configs will be ignored")
}

async fn inspect_container_ip(container_id: &str) -> Option<String> {
    let out = Command::new("docker")
        .args([
            "inspect",
            "-f",
            "{{range .NetworkSettings.Networks}}{{println .IPAddress}}{{end}}",
            container_id,
        ])
        .output()
        .await
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::trim)
        .find(|s| !s.is_empty())
        .map(str::to_owned)
}

fn parse_cgroup_kv(content: &str) -> BTreeMap<&str, u64> {
    let mut out = BTreeMap::new();
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        if let (Some(k), Some(v)) = (parts.next(), parts.next())
            && let Ok(n) = v.parse::<u64>()
        {
            out.insert(k, n);
        }
    }
    out
}

fn format_rustfs_cgroup_row(
    ts: &str,
    elapsed_s: u64,
    mem_current: u64,
    stat_text: &str,
    events_text: &str,
) -> String {
    let stat = parse_cgroup_kv(stat_text);
    let events = parse_cgroup_kv(events_text);
    let get = |m: &BTreeMap<&str, u64>, k: &str| m.get(k).copied().unwrap_or(0);
    format!(
        "{ts},{elapsed_s},{mem_current},{},{},{},{},{},{}\n",
        get(&stat, "anon"),
        get(&stat, "file"),
        get(&events, "high"),
        get(&events, "max"),
        get(&events, "oom"),
        get(&events, "oom_kill"),
    )
}

fn append_rustfs_cgroup_sample(cg_dir: &Path, csv_path: &Path, elapsed_s: u64) {
    use std::io::Write;
    let Ok(cur_s) = std::fs::read_to_string(cg_dir.join("memory.current")) else {
        return;
    };
    let Ok(cur) = cur_s.trim().parse::<u64>() else {
        return;
    };
    let stat_s = std::fs::read_to_string(cg_dir.join("memory.stat")).unwrap_or_default();
    let events_s = std::fs::read_to_string(cg_dir.join("memory.events")).unwrap_or_default();
    let ts = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let row = format_rustfs_cgroup_row(&ts, elapsed_s, cur, &stat_s, &events_s);
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(csv_path)
    {
        let _ = f.write_all(row.as_bytes());
    }
}

async fn sample_rustfs_cgroup_loop(
    cg_dir: &Path,
    csv_path: &Path,
    started: Instant,
    stop: Arc<tokio::sync::Notify>,
) {
    let _ = std::fs::write(
        csv_path,
        "ts,elapsed_s,mem_current,anon,file,high,max,oom,oom_kill\n",
    );
    loop {
        append_rustfs_cgroup_sample(cg_dir, csv_path, started.elapsed().as_secs());
        tokio::select! {
            _ = stop.notified() => {
                append_rustfs_cgroup_sample(cg_dir, csv_path, started.elapsed().as_secs());
                break;
            }
            _ = tokio::time::sleep(Duration::from_secs(10)) => {}
        }
    }
}

fn filter_risingwave_prom_metrics(body: &str) -> String {
    const PREFIXES: [&str; 4] = ["state_store_", "object_store_", "storage_", "hummock_"];
    let matches_prefix = |name: &str| PREFIXES.iter().any(|p| name.starts_with(p));
    let mut out = String::new();
    for line in body.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let metric_name = if let Some(rest) = trimmed.strip_prefix("# HELP ") {
            rest.split_whitespace().next().unwrap_or("")
        } else if let Some(rest) = trimmed.strip_prefix("# TYPE ") {
            rest.split_whitespace().next().unwrap_or("")
        } else if trimmed.starts_with('#') {
            ""
        } else {
            trimmed.split(['{', ' ', '\t']).next().unwrap_or("")
        };
        if matches_prefix(metric_name) {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

async fn scrape_rw_prom_once(
    client: &reqwest::Client,
    url: &str,
    prom_dir: &Path,
    elapsed_s: u64,
    full_name: Option<&str>,
) {
    let Ok(resp) = client.get(url).send().await else {
        return;
    };
    let Ok(body) = resp.text().await else {
        return;
    };
    if let Some(fname) = full_name {
        let _ = std::fs::write(prom_dir.join(fname), &body);
    }
    let ts = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let filtered = filter_risingwave_prom_metrics(&body);
    let content = format!("# ts={ts} elapsed_s={elapsed_s}\n{filtered}");
    let _ = std::fs::write(prom_dir.join(format!("prom_{elapsed_s:04}.txt")), content);
}

async fn scrape_rw_prom_loop(
    url: &str,
    prom_dir: &Path,
    started: Instant,
    stop: Arc<tokio::sync::Notify>,
) {
    let _ = std::fs::create_dir_all(prom_dir);
    let Ok(client) = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
    else {
        return;
    };
    let mut first = true;
    loop {
        let elapsed_s = started.elapsed().as_secs();
        let full = if first {
            first = false;
            Some("prom_first_full.txt")
        } else {
            None
        };
        scrape_rw_prom_once(&client, url, prom_dir, elapsed_s, full).await;
        tokio::select! {
            _ = stop.notified() => {
                scrape_rw_prom_once(
                    &client,
                    url,
                    prom_dir,
                    started.elapsed().as_secs(),
                    Some("prom_last_full.txt"),
                )
                .await;
                break;
            }
            _ = tokio::time::sleep(Duration::from_secs(60)) => {}
        }
    }
}

/// Parse `flink_metrics_latest.json` (written by `FlinkMetricsSampler`) for checkpoint counts.
pub fn read_flink_checkpoint_counts(dir: &Path) -> (Option<u64>, Option<u64>, Option<u64>) {
    let path = dir.join("flink_metrics_latest.json");
    let Ok(text) = std::fs::read_to_string(&path) else {
        return (None, None, None);
    };
    parse_flink_checkpoint_counts(&text)
}

fn parse_flink_checkpoint_counts(json_text: &str) -> (Option<u64>, Option<u64>, Option<u64>) {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(json_text) else {
        return (None, None, None);
    };
    let counts = v.pointer("/checkpoints/counts");
    let get = |k: &str| counts.and_then(|c| c.get(k)).and_then(|n| n.as_u64());
    (get("restored"), get("completed"), get("failed"))
}

/// Parse stdout of `com.rustdatalake.fraud.IcebergRowCounter`.
fn parse_iceberg_row_counter(stdout: &str) -> BTreeMap<String, (Option<u64>, Option<u64>, String)> {
    let mut out = BTreeMap::new();
    for line in stdout.lines() {
        let line = line.trim();
        let Some((lhs, rhs)) = line.split_once(':') else {
            continue;
        };
        let table = lhs.strip_prefix("fraud.").unwrap_or(lhs).trim().to_owned();
        let rhs = rhs.trim();
        if rhs == "NOT_EXISTS" {
            out.insert(table, (None, None, "NOT_EXISTS".into()));
            continue;
        }
        let mut recs = None;
        let mut files = None;
        for tok in rhs.split_whitespace() {
            if let Some(v) = tok.strip_prefix("total_records=") {
                recs = v.parse::<u64>().ok();
            } else if let Some(v) = tok.strip_prefix("total_data_files=") {
                files = v.parse::<u64>().ok();
            }
        }
        out.insert(table, (recs, files, rhs.to_owned()));
    }
    out
}

async fn resolve_lakekeeper_prefix(http: &reqwest::Client) -> String {
    if let Ok(resp) = http
        .get("http://127.0.0.1:8181/management/v1/warehouse")
        .send()
        .await
        && resp.status().is_success()
        && let Ok(v) = resp.json::<serde_json::Value>().await
        && let Some(arr) = v.get("warehouses").and_then(|w| w.as_array())
        && let Some(id) = arr
            .iter()
            .find(|w| w.get("name").and_then(|n| n.as_str()) == Some("lake"))
            .or_else(|| arr.first())
            .and_then(|w| w.get("warehouse-id").and_then(|id| id.as_str()))
    {
        return id.to_owned();
    }
    if let Ok(resp) = http
        .get("http://127.0.0.1:8181/catalog/v1/config?warehouse=lake")
        .send()
        .await
        && resp.status().is_success()
        && let Ok(v) = resp.json::<serde_json::Value>().await
        && let Some(p) = v
            .pointer("/overrides/prefix")
            .or_else(|| v.pointer("/defaults/prefix"))
            .and_then(|p| p.as_str())
    {
        return p.to_owned();
    }
    "lake".into()
}

async fn inspect_containers_end(tier_dir: &Path) -> Vec<String> {
    let mut ps = Command::new("docker");
    ps.args([
        "ps",
        "-a",
        "-q",
        "--filter",
        &format!("label=com.docker.compose.project={COMPOSE_PROJECT}"),
    ]);
    let Ok(out) = run_checked(ps, "docker ps -a").await else {
        return Vec::new();
    };
    let ids: Vec<&str> = out
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if ids.is_empty() {
        return Vec::new();
    }
    let mut insp = Command::new("docker");
    insp.arg("inspect").args(&ids);
    let Ok(json_out) = run_checked(insp, "docker inspect").await else {
        return Vec::new();
    };
    let Ok(items) = serde_json::from_str::<Vec<serde_json::Value>>(&json_out) else {
        return Vec::new();
    };
    let mut summary = Vec::new();
    let mut oom = Vec::new();
    for item in items {
        let name = item
            .pointer("/Config/Labels/com.docker.compose.service")
            .or_else(|| item.get("Name"))
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .trim_start_matches('/')
            .to_owned();
        let status = item
            .pointer("/State/Status")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_owned();
        let exit_code = item
            .pointer("/State/ExitCode")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let oom_killed = item
            .pointer("/State/OOMKilled")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let restart_count = item
            .get("RestartCount")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        if oom_killed || (status == "exited" && exit_code == 137) {
            oom.push(name.clone());
        }
        summary.push(serde_json::json!({
            "service": name,
            "status": status,
            "exit_code": exit_code,
            "oom_killed": oom_killed,
            "restart_count": restart_count,
        }));
    }
    let _ = write_json(&tier_dir.join("containers_end.json"), &summary);
    oom
}

async fn query_lakekeeper_table(
    http: &reqwest::Client,
    prefix: &str,
    table: &str,
) -> std::result::Result<(Option<u64>, Option<u64>, String), String> {
    let url = format!("http://127.0.0.1:8181/catalog/v1/{prefix}/namespaces/fraud/tables/{table}");
    let resp = http.get(&url).send().await.map_err(|e| e.to_string())?;
    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok((None, None, "NOT_EXISTS".into()));
    }
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|e| e.to_string())?;
    let cur_id = body
        .pointer("/metadata/current-snapshot-id")
        .and_then(|v| v.as_i64());
    let Some(cur_id) = cur_id else {
        return Ok((Some(0), Some(0), "snapshots=0".into()));
    };
    let snaps = body
        .pointer("/metadata/snapshots")
        .and_then(|v| v.as_array());
    if let Some(snaps) = snaps
        && let Some(snap) = snaps
            .iter()
            .find(|s| s.get("snapshot-id").and_then(|v| v.as_i64()) == Some(cur_id))
    {
        let get_sum = |k: &str| {
            snap.pointer(&format!("/summary/{k}")).and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
        };
        let recs = get_sum("total-records");
        let files = get_sum("total-data-files");
        return Ok((recs, files, format!("snapshot_id={cur_id}")));
    }
    Ok((Some(0), Some(0), format!("snapshot_id={cur_id} missing")))
}

fn parse_docker_network_ip(inspect_out: &str) -> Option<(String, String)> {
    inspect_out.lines().find_map(|line| {
        let mut parts = line.split_whitespace();
        let net = parts.next()?.trim();
        let ip = parts.next()?.trim();
        if net.is_empty() || ip.is_empty() {
            None
        } else {
            Some((net.to_owned(), ip.to_owned()))
        }
    })
}

async fn discover_hms_endpoint() -> Option<(String, String)> {
    let mut ps = Command::new("docker");
    ps.args([
        "ps",
        "-q",
        "--filter",
        &format!("label=com.docker.compose.project={COMPOSE_PROJECT}"),
        "--filter",
        "label=com.docker.compose.service=hive-metastore",
    ]);
    let cid = run_checked(ps, "docker ps hive-metastore").await.ok()?;
    let cid = cid.lines().next()?.trim().to_owned();
    if cid.is_empty() {
        return None;
    }
    let mut insp = Command::new("docker");
    insp.args([
        "inspect",
        "-f",
        "{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{$v.IPAddress}}\n{{end}}",
        &cid,
    ]);
    let nets = run_checked(insp, "docker inspect hive-metastore")
        .await
        .ok()?;
    parse_docker_network_ip(&nets)
}

async fn verify_lakehouse(
    group: &str,
    workload: WorkloadKind,
    broker: &Broker,
    stack: &Stack<'_>,
) -> LakehouseCheck {
    let start = Instant::now();
    let specs: Vec<(&str, &str)> = match workload {
        WorkloadKind::W1 => vec![("txn", TOPIC_TXN), ("decisions", TOPIC_DECISIONS)],
        WorkloadKind::W2 => vec![("transfer", TOPIC_TRANSFER)],
    };
    let mut expected: Vec<(String, u64)> = Vec::new();
    for (tbl, topic) in &specs {
        let count = match broker.partition(topic).await {
            Ok(p) => kafka::high_watermark(&p)
                .await
                .map(|hw| hw.max(0) as u64)
                .unwrap_or(0),
            Err(_) => 0,
        };
        expected.push(((*tbl).to_owned(), count));
    }

    if group.starts_with("r-") && workload == WorkloadKind::W2 {
        return LakehouseCheck {
            wait_secs: start.elapsed().as_secs_f64(),
            tables: expected
                .into_iter()
                .map(|(table, expected_records)| LakehouseTableCheck {
                    table,
                    expected_records,
                    actual_records: None,
                    data_files: None,
                    status: "NOT_CONFIGURED".into(),
                    detail: Some(
                        "T34 bench/fraud/r/03_lakehouse_sinks.sql sinks txn and decisions only"
                            .into(),
                    ),
                })
                .collect(),
        };
    }
    if !(group.starts_with("r-") || group.starts_with("f-") || group.starts_with("j-")) {
        return LakehouseCheck {
            wait_secs: start.elapsed().as_secs_f64(),
            tables: expected
                .into_iter()
                .map(|(table, expected_records)| LakehouseTableCheck {
                    table,
                    expected_records,
                    actual_records: None,
                    data_files: None,
                    status: "NOT_CONFIGURED".into(),
                    detail: Some(format!("group {group} has no Iceberg lakehouse sink")),
                })
                .collect(),
        };
    }

    let timeout = Duration::from_secs(150);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_default();
    let lk_prefix = if group.starts_with("r-") {
        resolve_lakekeeper_prefix(&http).await
    } else {
        "lake".into()
    };
    let j_hms = if group.starts_with("j-") {
        discover_hms_endpoint().await
    } else {
        None
    };

    let mut latest: Vec<LakehouseTableCheck>;
    loop {
        let mut results: Vec<LakehouseTableCheck> = Vec::new();
        if group.starts_with("r-") {
            for (tbl, exp) in &expected {
                match query_lakekeeper_table(&http, &lk_prefix, tbl).await {
                    Ok((recs, files, detail)) => {
                        let status = if recs == Some(*exp) {
                            "MATCH"
                        } else {
                            "PENDING"
                        };
                        results.push(LakehouseTableCheck {
                            table: tbl.clone(),
                            expected_records: *exp,
                            actual_records: recs,
                            data_files: files,
                            status: status.into(),
                            detail: Some(detail),
                        });
                    }
                    Err(e) => results.push(LakehouseTableCheck {
                        table: tbl.clone(),
                        expected_records: *exp,
                        actual_records: None,
                        data_files: None,
                        status: "ERROR".into(),
                        detail: Some(e),
                    }),
                }
            }
        } else if group.starts_with("f-") {
            let mut c = stack.compose();
            c.args([
                "exec",
                "-T",
                "jobmanager",
                "java",
                "-cp",
                "/opt/flink/lib/*:/opt/flink/usrlib/fraud-flink.jar",
                "com.rustdatalake.fraud.IcebergRowCounter",
            ]);
            for (tbl, _) in &expected {
                c.arg(tbl);
            }
            match run_checked(c, "flink IcebergRowCounter").await {
                Ok(out) => {
                    let parsed = parse_iceberg_row_counter(&out);
                    for (tbl, exp) in &expected {
                        let (recs, files, detail) = parsed.get(tbl).cloned().unwrap_or((
                            None,
                            None,
                            "missing output".into(),
                        ));
                        let status = if recs == Some(*exp) {
                            "MATCH"
                        } else {
                            "PENDING"
                        };
                        results.push(LakehouseTableCheck {
                            table: tbl.clone(),
                            expected_records: *exp,
                            actual_records: recs,
                            data_files: files,
                            status: status.into(),
                            detail: Some(detail),
                        });
                    }
                }
                Err(e) => {
                    for (tbl, exp) in &expected {
                        results.push(LakehouseTableCheck {
                            table: tbl.clone(),
                            expected_records: *exp,
                            actual_records: None,
                            data_files: None,
                            status: "ERROR".into(),
                            detail: Some(e.to_string()),
                        });
                    }
                }
            }
        } else if group.starts_with("j-") {
            if let Some((net, hms_ip)) = &j_hms {
                let mut c = Command::new("docker");
                c.args([
                    "run",
                    "--rm",
                    "--network",
                    net,
                    "--add-host",
                    &format!("hms.local:{hms_ip}"),
                    "-e",
                    "RDL_FLINK_HMS_URI=thrift://hms.local:9083",
                    "-e",
                    "RDL_FLINK_S3_ENDPOINT=http://minio:9000",
                    "-e",
                    "RDL_FLINK_WAREHOUSE=s3://lake/warehouse",
                    "-e",
                    "AWS_ACCESS_KEY_ID=benchminio",
                    "-e",
                    "AWS_SECRET_ACCESS_KEY=benchminiopass",
                    "-e",
                    "AWS_REGION=us-east-1",
                    "--entrypoint",
                    "java",
                    "rdl-fraud-flink:2.3.1-iceberg-1.12.0",
                    "-cp",
                    "/opt/flink/lib/*:/opt/flink/usrlib/fraud-flink.jar",
                    "com.rustdatalake.fraud.IcebergRowCounter",
                ]);
                for (tbl, _) in &expected {
                    c.arg(tbl);
                }
                match run_checked(c, "j-stack IcebergRowCounter").await {
                    Ok(out) => {
                        let parsed = parse_iceberg_row_counter(&out);
                        for (tbl, exp) in &expected {
                            let (recs, files, detail) = parsed.get(tbl).cloned().unwrap_or((
                                None,
                                None,
                                "missing output".into(),
                            ));
                            let status = if recs == Some(*exp) {
                                "MATCH"
                            } else {
                                "PENDING"
                            };
                            results.push(LakehouseTableCheck {
                                table: tbl.clone(),
                                expected_records: *exp,
                                actual_records: recs,
                                data_files: files,
                                status: status.into(),
                                detail: Some(detail),
                            });
                        }
                    }
                    Err(e) => {
                        for (tbl, exp) in &expected {
                            results.push(LakehouseTableCheck {
                                table: tbl.clone(),
                                expected_records: *exp,
                                actual_records: None,
                                data_files: None,
                                status: "ERROR".into(),
                                detail: Some(e.to_string()),
                            });
                        }
                    }
                }
            } else {
                for (tbl, exp) in &expected {
                    results.push(LakehouseTableCheck {
                        table: tbl.clone(),
                        expected_records: *exp,
                        actual_records: None,
                        data_files: None,
                        status: "ERROR".into(),
                        detail: Some("could not discover hive-metastore network".into()),
                    });
                }
            }
        }

        let all_match = results.iter().all(|r| r.status == "MATCH");
        latest = results;
        if all_match || start.elapsed() >= timeout {
            break;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }

    for r in &mut latest {
        if r.status == "PENDING" {
            r.status = "MISMATCH".into();
        }
    }
    LakehouseCheck {
        wait_secs: start.elapsed().as_secs_f64(),
        tables: latest,
    }
}

/// Options for Step-3 cold start and idle memory measurement (`rdl bench fraud cold-idle`).
#[derive(Clone, Debug)]
pub struct ColdIdleOptions {
    pub repo_root: PathBuf,
    pub group: String,
    pub profile_path: PathBuf,
    pub layout: Option<String>,
    pub output_dir: PathBuf,
    pub idle_secs: u64,
    pub workload: WorkloadKind,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ColdIdleRow {
    pub group: String,
    pub workload: String,
    pub compose_up_ms: u64,
    pub setup_ms: u64,
    pub cold_start_ms: u64,
    pub idle_secs: u64,
    pub engine_idle_mib_median: f64,
    pub lakehouse_idle_mib_median: f64,
    pub infra_idle_mib_median: f64,
    pub total_idle_mib_median: f64,
    pub total_idle_mib_peak: f64,
    pub sampler: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColdIdleSummary {
    pub row: ColdIdleRow,
    pub per_container_mib_median: BTreeMap<String, f64>,
    pub per_container_mib_peak: BTreeMap<String, f64>,
}

fn classify_container(container: &str) -> &'static str {
    let c = container.to_ascii_lowercase();
    if c.contains("redpanda") || c.contains("kafka") || c.contains("redis") {
        "infra"
    } else if c.contains("risingwave")
        || c.contains("spark")
        || c.contains("jobmanager")
        || c.contains("taskmanager")
    {
        "engine"
    } else {
        "lakehouse"
    }
}

fn median_f64(mut v: Vec<f64>) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

/// Measure cold-start time (`docker compose up` -> ready + setup) and idle memory (T14 methodology).
pub async fn cold_idle(o: &ColdIdleOptions) -> Result<ColdIdleSummary> {
    let profile = FraudProfile::load(&o.profile_path)?;
    let layout_name = o
        .layout
        .clone()
        .unwrap_or_else(|| profile.default_layout.clone());
    let layout = profile.layout(Some(&layout_name))?.clone();
    let (group, group_dir) = GroupConfig::load(&o.repo_root, &o.group)?;
    let group_out = o.output_dir.join(&group.name);
    std::fs::create_dir_all(&group_out).map_err(|e| FraudError::io(&group_out, e))?;

    let (env, effective_group) = build_stack_env(&profile, &layout, &group, o.workload, None, None);
    let base_stack = Stack {
        repo_root: &o.repo_root,
        group: &effective_group,
        group_dir: &group_dir,
        env,
    };
    let stack = base_stack.with_metrics_dir(&group_out);

    let _ = stack.down().await;
    let t0 = Instant::now();
    let res = async {
        stack.up().await?;
        let broker = Broker::connect_with_wait(BROKER_HOST, Duration::from_secs(120)).await?;
        broker.ensure_topics().await?;
        stack.wait_ready().await?;
        let compose_up_ms = t0.elapsed().as_millis() as u64;
        stack.setup().await?;
        let cold_start_ms = t0.elapsed().as_millis() as u64;
        let setup_ms = cold_start_ms.saturating_sub(compose_up_ms);

        let (kind, targets) = discover_containers(COMPOSE_PROJECT)?;
        let handle = PhaseSamplingHandle::start_labeled(
            ResourceSampler::new(kind, targets),
            effective_group.name.clone(),
            "idle".into(),
            "idle".into(),
            Duration::from_secs(1),
        );
        tokio::time::sleep(Duration::from_secs(o.idle_secs)).await;
        let samples = handle.stop().await;
        Ok::<_, FraudError>((
            compose_up_ms,
            setup_ms,
            cold_start_ms,
            kind.as_str().to_owned(),
            samples,
        ))
    }
    .await;

    if let Err(e) = stack.down().await {
        tracing::warn!(error = %e, "compose down failed after cold_idle");
    }
    let (compose_up_ms, setup_ms, cold_start_ms, sampler, samples) = res?;

    rdl_bench::write_resources_csv(&group_out.join("resources.csv"), &samples)?;

    const MIB: f64 = 1024.0 * 1024.0;
    let mut by_container: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    let mut by_ts_total: BTreeMap<String, f64> = BTreeMap::new();
    let mut by_ts_bucket: BTreeMap<(&'static str, String), f64> = BTreeMap::new();
    for s in &samples {
        let mib = s.mem_bytes as f64 / MIB;
        by_container
            .entry(s.container.clone())
            .or_default()
            .push(mib);
        *by_ts_total.entry(s.ts.clone()).or_insert(0.0) += mib;
        let bucket = classify_container(&s.container);
        *by_ts_bucket.entry((bucket, s.ts.clone())).or_insert(0.0) += mib;
    }

    let mut per_container_mib_median = BTreeMap::new();
    let mut per_container_mib_peak = BTreeMap::new();
    for (c, vals) in by_container {
        let peak = vals.iter().copied().fold(0.0f64, f64::max);
        per_container_mib_median.insert(c.clone(), median_f64(vals));
        per_container_mib_peak.insert(c, peak);
    }

    let bucket_med = |b: &'static str| {
        let vals: Vec<f64> = by_ts_bucket
            .iter()
            .filter(|((k, _), _)| *k == b)
            .map(|(_, v)| *v)
            .collect();
        median_f64(vals)
    };
    let totals: Vec<f64> = by_ts_total.values().copied().collect();
    let total_idle_mib_peak = totals.iter().copied().fold(0.0f64, f64::max);
    let total_idle_mib_median = median_f64(totals);

    let row = ColdIdleRow {
        group: effective_group.name.clone(),
        workload: o.workload.as_str().into(),
        compose_up_ms,
        setup_ms,
        cold_start_ms,
        idle_secs: o.idle_secs,
        engine_idle_mib_median: bucket_med("engine"),
        lakehouse_idle_mib_median: bucket_med("lakehouse"),
        infra_idle_mib_median: bucket_med("infra"),
        total_idle_mib_median,
        total_idle_mib_peak,
        sampler,
    };
    let summary = ColdIdleSummary {
        row: row.clone(),
        per_container_mib_median,
        per_container_mib_peak,
    };
    write_json(&group_out.join("cold_idle.json"), &summary)?;
    append_csv(&o.output_dir.join("fraud_cold_idle.csv"), &[row])?;
    Ok(summary)
}

/// Options for running the T37 multi-group formal suite (`rdl bench fraud suite`).
#[derive(Clone, Debug)]
pub struct SuiteOptions {
    pub repo_root: PathBuf,
    pub groups: Vec<String>,
    pub workloads: Vec<WorkloadKind>,
    pub source: SourceKind,
    pub rates: Vec<u32>,
    pub profile_path: PathBuf,
    pub layout: Option<String>,
    pub output_dir: PathBuf,
    pub datasets: DatasetPaths,
    pub model_file: Option<PathBuf>,
    pub warmup_secs: Option<u64>,
    pub measure_secs: Option<u64>,
    pub rdl_exe: PathBuf,
    pub stop_when_unsustainable: bool,
    pub resume: bool,
    pub verify_lakehouse: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SuiteTierRecord {
    pub group: String,
    pub workload: String,
    pub source: String,
    pub rate: u32,
    pub output_dir: String,
    pub status: String,
    pub tier: TierSummary,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SuiteProgress {
    pub started_ms: i64,
    pub updated_ms: i64,
    pub halted_reason: Option<String>,
    pub records: Vec<SuiteTierRecord>,
}

/// Run multiple `(group, workload, rate)` tiers in order, each into its own output directory,
/// with progressive stopping, resume support, and T37 stop-rule enforcement.
pub async fn run_suite(o: &SuiteOptions) -> Result<SuiteProgress> {
    std::fs::create_dir_all(&o.output_dir).map_err(|e| FraudError::io(&o.output_dir, e))?;
    let progress_path = o.output_dir.join("suite_progress.json");
    let mut progress = SuiteProgress {
        started_ms: now_ms(),
        updated_ms: now_ms(),
        halted_reason: None,
        records: Vec::new(),
    };

    for group in &o.groups {
        for &workload in &o.workloads {
            for &rate in &o.rates {
                let rate_out = o
                    .output_dir
                    .join(group)
                    .join(workload.as_str())
                    .join(format!("rate_{rate}"));
                let tier_subdir = rate_out.join(format!(
                    "{group}_{}_{}_{rate}",
                    workload.as_str(),
                    o.source.as_str()
                ));
                let tier_json = tier_subdir.join("tier.json");

                let (tier, resumed) = if o.resume
                    && rate_out.join("manifest.json").is_file()
                    && tier_json.is_file()
                    && let Ok(existing) = read_json::<TierSummary>(&tier_json)
                    && existing.error.is_none()
                {
                    tracing::info!(
                        group = %group,
                        workload = workload.as_str(),
                        rate,
                        check = %existing.check,
                        sustainable = ?existing.sustainable,
                        "suite resume: skipping completed tier"
                    );
                    (existing, true)
                } else {
                    let run_opts = RunOptions {
                        repo_root: o.repo_root.clone(),
                        group: group.clone(),
                        workload,
                        source: o.source,
                        rates: vec![rate],
                        profile_path: o.profile_path.clone(),
                        layout: o.layout.clone(),
                        output_dir: rate_out.clone(),
                        datasets: o.datasets.clone(),
                        model_file: o.model_file.clone(),
                        warmup_secs: o.warmup_secs,
                        measure_secs: o.measure_secs,
                        rdl_exe: o.rdl_exe.clone(),
                        stop_when_unsustainable: false,
                        resume: false,
                        verify_lakehouse: o.verify_lakehouse,
                        rw_barrier_interval_ms: None,
                        rw_checkpoint_frequency: None,
                    };
                    let summary = run(&run_opts).await?;
                    let t = summary
                        .tiers
                        .into_iter()
                        .next()
                        .unwrap_or_else(|| TierSummary {
                            rate,
                            check: "ERROR".into(),
                            offline_decisions: "skipped".into(),
                            error: Some("no tier summary returned".into()),
                            sustainable: Some(false),
                            ..TierSummary::default()
                        });
                    (t, false)
                };

                let status = if tier.error.is_some() {
                    "ERROR"
                } else if tier.is_sustainable_mismatch() {
                    "STOP_MISMATCH"
                } else if tier.sustainable == Some(true) {
                    "SUSTAINABLE"
                } else {
                    "UNSUSTAINABLE"
                };

                progress.records.push(SuiteTierRecord {
                    group: group.clone(),
                    workload: workload.as_str().into(),
                    source: o.source.as_str().into(),
                    rate,
                    output_dir: rate_out.display().to_string(),
                    status: if resumed {
                        format!("{status}(resumed)")
                    } else {
                        status.into()
                    },
                    tier: tier.clone(),
                });
                progress.updated_ms = now_ms();
                write_json(&progress_path, &progress)?;

                if tier.is_sustainable_mismatch() {
                    let msg = format!(
                        "STOP RULE #1: sustainable tier {group}/{}/{} had MISMATCH with ref_late=0 (check={}, offline={}, settle_reason={:?}, oom_killed={:?})",
                        workload.as_str(),
                        rate,
                        tier.check,
                        tier.offline_decisions,
                        tier.settle_reason,
                        tier.oom_killed_containers,
                    );
                    progress.halted_reason = Some(msg.clone());
                    write_json(&progress_path, &progress)?;
                    return Err(FraudError::Data(msg));
                }

                if tier.error.is_some() {
                    tracing::warn!(
                        group = %group,
                        workload = workload.as_str(),
                        rate,
                        error = ?tier.error,
                        "tier errored; skipping higher rates for this group/workload"
                    );
                    break;
                }
                if o.stop_when_unsustainable && tier.sustainable == Some(false) {
                    tracing::info!(
                        group = %group,
                        workload = workload.as_str(),
                        rate,
                        reasons = ?tier.unsustainable_reasons,
                        "tier unsustainable; stopping rate progression for this group/workload"
                    );
                    break;
                }
            }
        }
    }
    Ok(progress)
}

/// Check rows of a finished run (for printing).
pub fn read_check_rows(dir: &Path) -> Result<Vec<CheckRow>> {
    let path = dir.join("fraud_check.csv");
    let mut r = csv::Reader::from_path(&path)?;
    Ok(r.deserialize().collect::<std::result::Result<_, _>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::results::{AlertRow, FreshnessRow};

    #[test]
    fn sustainability_w1_checks_all_criteria() {
        let ok_load = LoadResult {
            measure_start_ms: 0,
            measure_end_ms: 600_000,
            sent: 600_000,
            completed: 598_000,
            errors: 0,
            latency: vec![LatencyRow {
                group: "r-redis".into(),
                workload: "w1".into(),
                source: "synthetic".into(),
                rate: 1000,
                stage: "client".into(),
                count: 598_000,
                errors: 0,
                p50_ms: 5.0,
                p95_ms: 15.0,
                p99_ms: 45.0,
                p999_ms: 90.0,
                max_ms: 150.0,
                mean_ms: 6.0,
            }],
            freshness: Some(FreshnessRow {
                group: "r-redis".into(),
                source: "synthetic".into(),
                rate: 1000,
                probes: 600,
                timeouts: 0,
                p50_ms: 300.0,
                p95_ms: 900.0,
                p99_ms: 1500.0,
                max_ms: 1800.0,
            }),
            ..LoadResult::default()
        };
        let s = evaluate_sustainability(WorkloadKind::W1, 1000, &ok_load, 10.0);
        assert!(s.sustainable, "expected sustainable: {:?}", s.reasons);

        let mut slow_fresh = ok_load.clone();
        if let Some(f) = &mut slow_fresh.freshness {
            f.p99_ms = 2500.0;
        }
        let s2 = evaluate_sustainability(WorkloadKind::W1, 1000, &slow_fresh, 10.0);
        assert!(!s2.sustainable);
        assert!(s2.reasons.iter().any(|r| r.contains("freshness p99")));

        let s3 = evaluate_sustainability(WorkloadKind::W1, 1000, &ok_load, 31.5);
        assert!(!s3.sustainable);
        assert!(s3.reasons.iter().any(|r| r.contains("settle_secs")));
    }

    #[test]
    fn sustainability_w2_checks_alert_p99_and_rate() {
        let ok_w2 = LoadResult {
            measure_start_ms: 0,
            measure_end_ms: 600_000,
            sent: 300_000,
            completed: 300_000,
            alerts: vec![AlertRow {
                group: "f-tuned".into(),
                source: "synthetic".into(),
                rate: 500,
                rule: "fan_in".into(),
                alerts: 500,
                unmatched: 0,
                p50_ms: 10.0,
                p95_ms: 100.0,
                p99_ms: 800.0,
                max_ms: 1200.0,
            }],
            ..LoadResult::default()
        };
        assert!(evaluate_sustainability(WorkloadKind::W2, 500, &ok_w2, 12.0).sustainable);

        let mut slow_alert = ok_w2;
        slow_alert.alerts[0].p99_ms = 12_000.0;
        let s = evaluate_sustainability(WorkloadKind::W2, 500, &slow_alert, 12.0);
        assert!(!s.sustainable);
        assert!(s.reasons.iter().any(|r| r.contains("alert fan_in p99")));
    }

    #[test]
    fn parses_flink_checkpoints_and_iceberg_counter() {
        let json = r#"{"checkpoints":{"counts":{"restored":2,"completed":15,"failed":1}}}"#;
        assert_eq!(
            parse_flink_checkpoint_counts(json),
            (Some(2), Some(15), Some(1))
        );
        let out = "fraud.txn: snapshot_id=123 total_records=50037 total_data_files=4\nfraud.decisions: NOT_EXISTS\n";
        let m = parse_iceberg_row_counter(out);
        assert_eq!(
            m.get("txn").map(|(r, f, _)| (*r, *f)),
            Some((Some(50037), Some(4)))
        );
        assert_eq!(
            m.get("decisions").map(|(r, f, _)| (*r, *f)),
            Some((None, None))
        );
    }

    #[test]
    fn phases_follow_measure_window() {
        let mk = |ts: &str| ResourceSample {
            stack: "ref".into(),
            scale: "500".into(),
            phase: "run".into(),
            ts: ts.into(),
            container: "redis".into(),
            mem_bytes: 1,
            cpu_usec: 1,
        };
        let mut s = vec![
            mk("2025-12-09T00:00:00.000Z"),
            mk("2025-12-09T00:00:10.000Z"),
            mk("2025-12-09T00:00:20.000Z"),
        ];
        let start = chrono::DateTime::parse_from_rfc3339("2025-12-09T00:00:05Z")
            .map_or(0, |d| d.timestamp_millis());
        label_phases(&mut s, start, start + 10_000);
        let phases: Vec<_> = s.iter().map(|x| x.phase.as_str()).collect();
        assert_eq!(phases, ["warmup", "measure", "drain"]);
    }

    #[test]
    fn summary_requires_matches() {
        let ok = TierSummary {
            rate: 500,
            check: "MATCH".into(),
            offline_decisions: "MATCH (10000)".into(),
            ..TierSummary::default()
        };
        let mut s = RunSummary {
            output_dir: PathBuf::new(),
            tiers: vec![ok.clone()],
        };
        assert!(s.all_match());
        s.tiers.push(TierSummary {
            check: "MISMATCH".into(),
            ..ok
        });
        assert!(!s.all_match());
    }

    #[test]
    fn broker_kinds_map_to_compose_services() {
        use crate::config::BrokerKind;
        assert_eq!(BrokerKind::Redpanda.service(), "redpanda");
        assert_eq!(BrokerKind::Kafka.service(), "kafka");
    }

    #[test]
    fn parses_rustfs_cgroup_and_risingwave_prom_helpers() {
        let row = format_rustfs_cgroup_row(
            "2026-12-12T00:00:00.000Z",
            10,
            805_306_368,
            "anon 12345\nfile 67890\nanon_thp 999\n",
            "low 0\nhigh 4\nmax 12\noom 1\noom_kill 0\n",
        );
        assert_eq!(
            row,
            "2026-12-12T00:00:00.000Z,10,805306368,12345,67890,4,12,1,0\n"
        );
        assert!(has_ignored_risingwave_configs(
            "WARN rw: These configs will be ignored because ..."
        ));
        assert!(!has_ignored_risingwave_configs("INFO rw: compute ready"));

        let prom = concat!(
            "# HELP state_store_block_cache_usage_ratio Block cache usage\n",
            "# TYPE state_store_block_cache_usage_ratio gauge\n",
            "state_store_block_cache_usage_ratio{node=\"1\"} 0.87\n",
            "object_store_read_bytes{type=\"s3\"} 1048576\n",
            "unrelated_metric{a=\"b\"} 42\n",
        );
        let filtered = filter_risingwave_prom_metrics(prom);
        assert!(filtered.contains("state_store_block_cache_usage_ratio{node=\"1\"} 0.87"));
        assert!(filtered.contains("object_store_read_bytes{type=\"s3\"} 1048576"));
        assert!(!filtered.contains("unrelated_metric"));

        assert_eq!(
            parse_docker_network_ip("rdl-fraud_default 172.22.0.5\n"),
            Some(("rdl-fraud_default".into(), "172.22.0.5".into()))
        );
        assert_eq!(parse_docker_network_ip("empty_net \n"), None);
    }
}
