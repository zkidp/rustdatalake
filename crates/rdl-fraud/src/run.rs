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
    event::now_ms,
    kafka::Broker,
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
    o: &'a RunOptions,
    group: &'a GroupConfig,
    group_dir: &'a Path,
    env: BTreeMap<String, String>,
}

impl Stack<'_> {
    fn compose(&self) -> Command {
        let mut c = Command::new("docker");
        c.arg("compose")
            .arg("-p")
            .arg(COMPOSE_PROJECT)
            .arg("-f")
            .arg(
                self.o
                    .repo_root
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

    let mut env: BTreeMap<String, String> = BTreeMap::new();
    env.insert("RDL_FRAUD_STACK_CPUS".into(), layout.stack.clone());
    env.insert("RDL_FRAUD_LOAD_CPUS".into(), layout.load.clone());
    for (k, v) in &profile.memory {
        env.insert(format!("RDL_FRAUD_MEM_{}", k.to_uppercase()), v.clone());
    }
    env.insert("RDL_FRAUD_WORKLOAD".into(), o.workload.as_str().into());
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
    let stack = Stack {
        o,
        group: &group,
        group_dir: &group_dir,
        env,
    };

    // Long-term profiles (W1) are computed once per run from the source's history.
    let profiles_file = o.output_dir.join("profiles.csv");
    if o.workload == WorkloadKind::W1 {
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
            group.name,
            o.workload.as_str(),
            o.source.as_str()
        ));
        std::fs::create_dir_all(&tier_dir).map_err(|e| FraudError::io(&tier_dir, e))?;
        let ctx = TierCtx {
            o,
            profile: &profile,
            stack: &stack,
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
        if let Err(e) = stack.down().await {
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
                ..TierSummary::default()
            },
        };
        rdl_bench::write_resources_csv(&tier_dir.join("resources.csv"), &tier_samples)?;
        all_samples.extend(tier_samples);
        write_json(&tier_dir.join("tier.json"), &tier)?;
        summary.tiers.push(tier);
    }
    rdl_bench::write_resources_csv(&o.output_dir.join("resources.csv"), &all_samples)?;

    let (git_commit, git_dirty) = rdl_bench::manifest::collect_git_info(&o.repo_root);
    let manifest = FraudManifest {
        kind: "fraud".into(),
        created_ms: now_ms(),
        git_commit,
        git_dirty,
        machine: rdl_bench::manifest::collect_machine_info(),
        group: group.clone(),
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
        images: stack.images().await,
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

        // Settle, then check.
        let store = AnyStore::connect(&store_url, 2).await?;
        let (settle_secs, _) = check::wait_settled(
            &store,
            &broker,
            c.profile.run.settle_stable_polls,
            Duration::from_secs(c.profile.run.settle_timeout_secs),
        )
        .await?;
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
        let outcome: CheckOutcome = check::run(&check_opts).await?;
        write_json(&c.tier_dir.join("check.json"), &outcome)?;

        stop.store(true, Ordering::SeqCst);
        let _ = proc_task.await;
        let container_samples = handle.stop().await;
        if let Ok(mut s) = samples.lock() {
            s.extend(container_samples);
        }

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
            check: outcome.status().into(),
            offline_decisions: outcome.offline_status(),
        };
        append_csv(&out.join("fraud_throughput.csv"), &[tp])?;
        Ok((
            TierSummary {
                rate: c.rate,
                check: outcome.status().into(),
                offline_decisions: outcome.offline_status(),
                ref_late: outcome.ref_late,
                engine_late: outcome.engine_late,
                diffs: outcome.diffs.clone(),
                offline_diffs: outcome.offline_diffs.clone(),
                error: None,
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

/// Check rows of a finished run (for printing).
pub fn read_check_rows(dir: &Path) -> Result<Vec<CheckRow>> {
    let path = dir.join("fraud_check.csv");
    let mut r = csv::Reader::from_path(&path)?;
    Ok(r.deserialize().collect::<std::result::Result<_, _>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
