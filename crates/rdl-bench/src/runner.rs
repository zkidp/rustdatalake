use std::{
    collections::BTreeMap,
    env,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

use chrono::Utc;
use rdl_common::Config;
use rdl_init::S3HealthPath;
use rdl_loader::{Scale, WriteOptions};
use serde::Deserialize;

use crate::{
    BenchError,
    adapter::{from_arrow_batches, from_spark_tsv, from_tpch_answer},
    compare::{QueryStatus, ResultSet, compare_results},
    manifest::{
        DiagnosticEvent, ImageRecord, Manifest, StackJTimingInfo, collect_git_info,
        collect_machine_info, inspect_images,
    },
    plan::{BenchPlan, ScheduledRun, StackConfig, StackKind, StackSelection},
    profile::BenchProfile,
    sampler::{
        PhaseSamplingHandle, ResourceSample, ResourceSampler, SamplerKind, discover_containers,
        is_cgroup_v2_available,
    },
    spark::SparkSession,
    summary::{
        QueryRecord, RunSummaryInput, SummaryRow, compute_summary_row, write_queries_csv,
        write_resources_csv, write_summary_csv,
    },
    tpch::{
        TPCH_QUERIES, default_answers_dir, ensure_sf1_answer_with_client, load_query_sql,
        query_by_id,
    },
    versions::LockedImages,
};

const TPCH_TABLE_NAMES: [&str; 8] = [
    "region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem",
];

const IDLE_SAMPLE_COUNT: usize = 10;

const OVERRIDDEN_ENV_KEYS: [&str; 20] = [
    "RDL_ENV_FILE",
    "RDL_S3_ENDPOINT",
    "RDL_WAREHOUSE_S3_ENDPOINT",
    "RDL_LAKEKEEPER_URL",
    "RDL_WAREHOUSE",
    "RDL_NAMESPACE",
    "RDL_S3_HEALTH_PATH",
    "RUSTFS_ACCESS_KEY",
    "RUSTFS_SECRET_KEY",
    "RUSTFS_IMAGE",
    "MINIO_IMAGE",
    "POSTGRES_IMAGE",
    "LAKEKEEPER_IMAGE",
    "HIVE_METASTORE_IMAGE",
    "SPARK_IMAGE",
    "MINIO_ROOT_USER",
    "MINIO_ROOT_PASSWORD",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "LAKEKEEPER__PG_ENCRYPTION_KEY",
];

/// Options controlling a `rdl bench` invocation.
#[derive(Clone, Debug)]
pub struct BenchOptions {
    pub repo_root: PathBuf,
    pub selection: StackSelection,
    pub profile_name: String,
    pub seed_override: Option<u64>,
    pub output_dir_override: Option<PathBuf>,
    pub idle_wait_override_secs: Option<u64>,
    pub dry_run: bool,
}

/// Prepared per-run resources built on the single main thread before creating the Tokio runtime.
pub struct PreparedRun {
    pub scheduled: ScheduledRun,
    pub scale: Scale,
    pub compose_project: String,
    pub env_path: PathBuf,
    pub limits_path: PathBuf,
    pub config: Config,
}

/// Fully prepared benchmark session holding temporary `.env`/override files (removed on Drop).
pub struct PreparedBench {
    pub repo_root: PathBuf,
    pub profile: BenchProfile,
    pub locked_images: LockedImages,
    pub plan: BenchPlan,
    pub output_dir: PathBuf,
    pub timestamp_utc: String,
    pub runs: Vec<PreparedRun>,
    temp_root: PathBuf,
}

impl Drop for PreparedBench {
    fn drop(&mut self) {
        if let Err(err) = fs::remove_dir_all(&self.temp_root) {
            tracing::warn!(path = %self.temp_root.display(), error = %err, "failed removing temporary bench dir");
        }
    }
}

/// Final outcome returned to the CLI layer after completing a benchmark run.
#[derive(Clone, Debug)]
pub struct BenchOutcome {
    pub output_dir: PathBuf,
    pub summary_rows: Vec<SummaryRow>,
    pub diagnostics: Vec<DiagnosticEvent>,
    pub sampler: SamplerKind,
}

/// Load profile + `versions.lock`, build the deterministic plan, generate isolated per-run `.env`
/// and Compose limit override files, and construct each run's [`Config`] while single-threaded.
///
/// Must be called on the main thread before spawning worker threads (e.g. before creating a
/// multi-threaded Tokio runtime) so temporary `RDL_ENV_FILE` loading is strictly sound.
pub fn prepare_bench(options: &BenchOptions) -> Result<PreparedBench, BenchError> {
    let profile_path = options
        .repo_root
        .join("bench")
        .join("profiles")
        .join(format!("{}.toml", options.profile_name));
    let mut profile = BenchProfile::load(&profile_path)?;
    if let Some(seed) = options.seed_override {
        profile.seed = seed;
    }
    if let Some(idle_secs) = options.idle_wait_override_secs {
        profile.idle_wait_secs = idle_secs;
    }
    profile.validate()?;

    let locked_images = LockedImages::load(&options.repo_root.join("versions.lock"))?;
    let scales = profile.parsed_scales()?;
    let plan = BenchPlan::generate(
        profile.seed,
        &scales,
        options.selection,
        profile.warm_rounds,
    );

    let now = Utc::now();
    let timestamp_dir = now.format("%Y%m%dT%H%M%SZ").to_string();
    let timestamp_utc = now.format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let output_dir = options.output_dir_override.clone().unwrap_or_else(|| {
        options
            .repo_root
            .join("results")
            .join(&profile.name)
            .join(&timestamp_dir)
    });

    let run_nonce = random_hex(8)?;
    let temp_root = env::temp_dir().join(format!("rdl-bench-{run_nonce}"));
    fs::create_dir_all(&temp_root).map_err(|source| BenchError::Io {
        path: temp_root.clone(),
        source,
    })?;

    let mut runs = Vec::with_capacity(plan.runs.len());
    for (idx, scheduled) in plan.runs.iter().enumerate() {
        let scale: Scale = scheduled
            .scale
            .parse()
            .map_err(|_| BenchError::Config(format!("invalid scale {}", scheduled.scale)))?;
        let run_dir = temp_root.join(format!(
            "run-{idx:02}-{}-{}-sf{}",
            scheduled.stack,
            scheduled.config,
            scheduled.scale.replace('.', "_")
        ));
        fs::create_dir_all(&run_dir).map_err(|source| BenchError::Io {
            path: run_dir.clone(),
            source,
        })?;

        let env_path = run_dir.join(".env");
        let limits_path = run_dir.join("compose.limits.yaml");
        write_stack_env(&env_path, scheduled.stack, &locked_images)?;
        let limits_yaml = profile.compose_limits_yaml(scheduled.stack)?;
        fs::write(&limits_path, limits_yaml).map_err(|source| BenchError::Io {
            path: limits_path.clone(),
            source,
        })?;

        let config = load_config_from_env_file_single_threaded(&env_path)?;
        let compose_project = format!(
            "rdl-bench-{}-{}-{}-{}",
            scheduled.stack,
            scheduled.config,
            idx,
            &run_nonce[..8]
        );
        runs.push(PreparedRun {
            scheduled: scheduled.clone(),
            scale,
            compose_project,
            env_path,
            limits_path,
            config,
        });
    }

    Ok(PreparedBench {
        repo_root: options.repo_root.clone(),
        profile,
        locked_images,
        plan,
        output_dir,
        timestamp_utc,
        runs,
        temp_root,
    })
}

/// Execute all runs in a [`PreparedBench`] and persist CSVs and `manifest.json`.
pub async fn run_prepared_bench<F>(
    prepared: &PreparedBench,
    mut on_progress: F,
) -> Result<BenchOutcome, BenchError>
where
    F: FnMut(&str),
{
    fs::create_dir_all(&prepared.output_dir).map_err(|source| BenchError::Io {
        path: prepared.output_dir.clone(),
        source,
    })?;

    let mut all_queries: Vec<QueryRecord> = Vec::new();
    let mut all_resources: Vec<ResourceSample> = Vec::new();
    let mut summary_rows: Vec<SummaryRow> = Vec::new();
    let mut diagnostics: Vec<DiagnosticEvent> = Vec::new();
    let mut inspected_images: BTreeMap<String, Vec<ImageRecord>> = BTreeMap::new();
    let mut answer_verification: BTreeMap<String, String> = BTreeMap::new();
    let mut cross_stack_baselines: BTreeMap<String, BTreeMap<u8, ResultSet>> = BTreeMap::new();
    let mut active_sampler = if is_cgroup_v2_available() {
        SamplerKind::CgroupV2
    } else {
        SamplerKind::DockerStats
    };

    let (git_commit, git_dirty) = collect_git_info(&prepared.repo_root);
    let machine = collect_machine_info();

    // Load SF1 answers up front if any run uses Scale::Sf1.
    let mut sf1_answers: Option<BTreeMap<u8, ResultSet>> = None;
    if prepared.runs.iter().any(|r| r.scale == Scale::Sf1) {
        on_progress("Preparing SHA-256 verified TPC-H SF1 reference answers...");
        let answers = load_sf1_answers(&prepared.repo_root).await?;
        sf1_answers = Some(answers);
        answer_verification.insert("1".into(), "official-tpch-sf1-sha256-verified".into());
    }

    let total_runs = prepared.runs.len();
    for (idx, run) in prepared.runs.iter().enumerate() {
        on_progress(&format!(
            "[{}/{}] Running stack={} config={} scale=SF{} (seed={})",
            idx + 1,
            total_runs,
            run.scheduled.stack,
            run.scheduled.config,
            run.scheduled.scale,
            prepared.profile.seed,
        ));

        // Resolve expected answers for this scale.
        let scale_answers = if run.scale == Scale::Sf1 {
            sf1_answers.as_ref()
        } else {
            // Check optional external answer dir for non-SF1 scales (e.g. RDL_TPCH_SF10_ANSWERS_DIR).
            let env_key = format!(
                "RDL_TPCH_SF{}_ANSWERS_DIR",
                run.scheduled.scale.replace('.', "_")
            );
            if !cross_stack_baselines.contains_key(&run.scheduled.scale)
                && let Some(dir) = env::var_os(&env_key).filter(|v| !v.is_empty())
            {
                let loaded = load_external_answers(Path::new(&dir))?;
                cross_stack_baselines.insert(run.scheduled.scale.clone(), loaded);
                answer_verification.insert(
                    run.scheduled.scale.clone(),
                    format!("external-answers-dir ({env_key})"),
                );
            }
            cross_stack_baselines.get(&run.scheduled.scale)
        };

        let single = execute_single_run(prepared, run, scale_answers, &mut on_progress).await;

        if let Some(sampler_used) = single.sampler_used {
            active_sampler = sampler_used;
        }
        if !single.captured_baseline.is_empty()
            && run.scale != Scale::Sf1
            && !cross_stack_baselines.contains_key(&run.scheduled.scale)
        {
            cross_stack_baselines.insert(run.scheduled.scale.clone(), single.captured_baseline);
            answer_verification
                .entry(run.scheduled.scale.clone())
                .or_insert_with(|| {
                    format!(
                        "cross-stack-baseline-from-{}-{}",
                        run.scheduled.stack, run.scheduled.config
                    )
                });
        }
        if let Some(records) = single.image_records {
            inspected_images.insert(run.scheduled.stack.as_str().to_owned(), records);
        }

        all_queries.extend(single.queries);
        all_resources.extend(single.resources);
        diagnostics.extend(single.diagnostics);
        summary_rows.push(single.summary);

        // Persist incrementally after each run so completed stack outputs are never lost.
        persist_outputs(
            prepared,
            &all_queries,
            &all_resources,
            &summary_rows,
            &diagnostics,
            active_sampler,
            &answer_verification,
            &inspected_images,
            &git_commit,
            git_dirty,
            &machine,
        )?;
    }

    // Also ensure manifest is written even if `runs` was somehow empty.
    persist_outputs(
        prepared,
        &all_queries,
        &all_resources,
        &summary_rows,
        &diagnostics,
        active_sampler,
        &answer_verification,
        &inspected_images,
        &git_commit,
        git_dirty,
        &machine,
    )?;

    Ok(BenchOutcome {
        output_dir: prepared.output_dir.clone(),
        summary_rows,
        diagnostics,
        sampler: active_sampler,
    })
}

#[allow(clippy::too_many_arguments)]
fn persist_outputs(
    prepared: &PreparedBench,
    queries: &[QueryRecord],
    resources: &[ResourceSample],
    summary_rows: &[SummaryRow],
    diagnostics: &[DiagnosticEvent],
    sampler: SamplerKind,
    answer_verification: &BTreeMap<String, String>,
    inspected_images: &BTreeMap<String, Vec<ImageRecord>>,
    git_commit: &str,
    git_dirty: Option<bool>,
    machine: &crate::manifest::MachineInfo,
) -> Result<(), BenchError> {
    write_queries_csv(&prepared.output_dir.join("queries.csv"), queries)?;
    write_resources_csv(&prepared.output_dir.join("resources.csv"), resources)?;
    write_summary_csv(&prepared.output_dir.join("summary.csv"), summary_rows)?;

    let cloud_overrides = cloud_spark_tuned_overrides(&prepared.profile);
    let manifest = Manifest {
        timestamp_utc: prepared.timestamp_utc.clone(),
        git_commit: git_commit.to_owned(),
        git_dirty,
        seed: prepared.profile.seed,
        sampler,
        host_process_sampling: "Linux /proc/self (container=rdl-datafusion) during R/M query phases; idle memory measures containers only".into(),
        answer_verification: answer_verification.clone(),
        profile: prepared.profile.clone(),
        service_limits: prepared.profile.limits.stacks.clone(),
        stack_j_timing: StackJTimingInfo {
            mode: "persistent-spark-sql-session".into(),
            description: "Single long-lived spark-sql JVM session inside the Spark container executes all queries sequentially; exec_ms measures per-query execution via Spark 'Time taken:' excluding JVM startup, while session_start is recorded separately in queries.csv and included in cold_start_ms.".into(),
            default_conf: "bench/stacks/j/conf/default.conf".into(),
            tuned_conf: "bench/stacks/j/conf/tuned.conf".into(),
            cloud_tuned_overrides: cloud_overrides,
        },
        plan: prepared.plan.clone(),
        machine: machine.clone(),
        locked_images: prepared.locked_images.images.clone(),
        inspected_images: inspected_images.clone(),
        diagnostics: diagnostics.to_vec(),
    };
    manifest.write_json(&prepared.output_dir.join("manifest.json"))
}

struct SingleRunOutput {
    queries: Vec<QueryRecord>,
    resources: Vec<ResourceSample>,
    summary: SummaryRow,
    diagnostics: Vec<DiagnosticEvent>,
    sampler_used: Option<SamplerKind>,
    image_records: Option<Vec<ImageRecord>>,
    captured_baseline: BTreeMap<u8, ResultSet>,
}

async fn execute_single_run<F>(
    prepared: &PreparedBench,
    run: &PreparedRun,
    expected_answers: Option<&BTreeMap<u8, ResultSet>>,
    on_progress: &mut F,
) -> SingleRunOutput
where
    F: FnMut(&str),
{
    let stack = run.scheduled.stack;
    let config = run.scheduled.config;
    let scale_str = run.scheduled.scale.as_str();
    let compose_file = compose_file_for(stack);

    let mut queries = Vec::new();
    let mut resources = Vec::new();
    let mut diagnostics = Vec::new();
    let mut captured_baseline = BTreeMap::new();

    let mut guard = ComposeGuard {
        repo_root: prepared.repo_root.clone(),
        compose_file: compose_file.to_owned(),
        env_path: run.env_path.clone(),
        limits_path: run.limits_path.clone(),
        project: run.compose_project.clone(),
        include_seed_profile: stack == StackKind::J,
        active: false,
    };

    // Pre-build Stack J custom images (HMS + Spark with pinned Iceberg JARs) before cold-start timing.
    if stack == StackKind::J {
        on_progress("  Preparing Stack J images (docker compose build)...");
        if let Err(err) = guard.compose(&["build"]) {
            return failed_startup(
                stack,
                config,
                scale_str,
                format!("docker compose build failed: {err}"),
                queries,
                resources,
                diagnostics,
            );
        }
    }

    // Step 2.1: Clean slate with `docker compose down -v`.
    on_progress("  Step 1/8: Cleaning slate (docker compose down -v)...");
    if let Err(err) = guard.down() {
        tracing::warn!(error = %err, "initial docker compose down -v returned error");
    }

    // Step 2.2: Record start time and launch stack with resource limits override.
    on_progress("  Step 2/8: Starting stack with resource limits...");
    guard.active = true;
    let cold_start_t0 = Instant::now();
    let up_args: &[&str] = if stack == StackKind::J {
        &["up", "-d", "--no-build", "--wait", "--wait-timeout", "180"]
    } else {
        &["up", "-d", "--wait", "--wait-timeout", "180"]
    };
    if let Err(err) = guard.compose(up_args) {
        // Stop rule: record FAIL as-is; never relax limits or retry.
        let _ = guard.down();
        return failed_startup(
            stack,
            config,
            scale_str,
            format!("stack failed to start within resource limits: {err}"),
            queries,
            resources,
            diagnostics,
        );
    }

    let extra_spark_confs = spark_confs_for(&prepared.profile, config);

    // Step 2.3: Cold start probe (`SELECT 1` + reading table/catalog metadata).
    on_progress("  Step 3/8: Running cold-start probe (SELECT 1 + metadata)...");
    let cold_start_res: Result<f64, BenchError> = match stack {
        StackKind::R | StackKind::M => {
            let health = if stack == StackKind::M {
                S3HealthPath::Minio
            } else {
                S3HealthPath::RustFs
            };
            async {
                run_rdl_init_steps(&run.config, &health).await?;
                let probe_ctx = rdl_sql::connect(&run.config).await?;
                let _ = rdl_sql::run_query(&probe_ctx, "SELECT 1").await?;
                let _ = rdl_sql::run_query(
                    &probe_ctx,
                    "SELECT table_name FROM information_schema.tables LIMIT 1",
                )
                .await?;
                Ok(cold_start_t0.elapsed().as_secs_f64() * 1_000.0)
            }
            .await
        }
        StackKind::J => {
            async {
                let mut probe_session = SparkSession::start(
                    &prepared.repo_root,
                    &run.compose_project,
                    &run.env_path,
                    &run.limits_path,
                    config,
                    &extra_spark_confs,
                    Duration::from_secs(180),
                )
                .await?;
                let probe_res = async {
                    probe_session
                        .execute(
                            "CREATE NAMESPACE IF NOT EXISTS hms.demo",
                            Duration::from_secs(60),
                        )
                        .await?;
                    probe_session
                        .execute("SELECT 1", Duration::from_secs(60))
                        .await?;
                    probe_session
                        .execute("SHOW TABLES IN hms.demo", Duration::from_secs(60))
                        .await?;
                    Ok::<(), BenchError>(())
                }
                .await;
                let elapsed_ms = cold_start_t0.elapsed().as_secs_f64() * 1_000.0;
                probe_session.close().await;
                probe_res?;
                Ok(elapsed_ms)
            }
            .await
        }
    };

    let cold_start_ms = match cold_start_res {
        Ok(ms) => ms,
        Err(err) => {
            let _ = guard.down();
            return failed_startup(
                stack,
                config,
                scale_str,
                format!("cold-start probe failed: {err}"),
                queries,
                resources,
                diagnostics,
            );
        }
    };
    on_progress(&format!(
        "    Cold start complete: {:.2}s",
        cold_start_ms / 1_000.0
    ));

    // Step 2.4: Seed TPC-H dataset (recorded separately from cold start).
    on_progress(&format!("  Step 4/8: Seeding TPC-H SF{scale_str}..."));
    let seed_t0 = Instant::now();
    let seed_res = match stack {
        StackKind::R | StackKind::M => seed_lakekeeper_stack(&prepared.repo_root, run).await,
        StackKind::J => seed_stack_j(&prepared.repo_root, &guard, run, &extra_spark_confs).await,
    };
    if let Err(err) = seed_res {
        let _ = guard.down();
        return failed_startup(
            stack,
            config,
            scale_str,
            format!("seeding failed: {err}"),
            queries,
            resources,
            diagnostics,
        );
    }
    let seed_ms = seed_t0.elapsed().as_secs_f64() * 1_000.0;
    on_progress(&format!("    Seeding complete: {:.2}s", seed_ms / 1_000.0));

    // Discover active runtime containers (after temporary seed Lakekeeper has been removed for J).
    let (sampler_kind, container_targets) = match discover_containers(&run.compose_project) {
        Ok(found) => found,
        Err(err) => {
            let _ = guard.down();
            return failed_startup(
                stack,
                config,
                scale_str,
                format!("container discovery failed: {err}"),
                queries,
                resources,
                diagnostics,
            );
        }
    };
    on_progress(&format!(
        "    Resource sampler: {} ({} containers)",
        sampler_kind.as_str(),
        container_targets.len()
    ));

    // Step 2.5: Idle wait (default 5 minutes) followed by steady-state idle memory sampling.
    let idle_wait_secs = prepared.profile.idle_wait_secs;
    on_progress(&format!(
        "  Step 5/8: Waiting {idle_wait_secs}s before sampling idle memory..."
    ));
    if idle_wait_secs > 0 {
        tokio::time::sleep(Duration::from_secs(idle_wait_secs)).await;
    }
    let sample_interval = Duration::from_millis(prepared.profile.sample_interval_ms);
    let idle_phase = phase_label(config, "idle");
    let mut idle_sampler = ResourceSampler::new(sampler_kind, container_targets.clone(), false);
    let mut idle_samples = Vec::new();
    for sample_idx in 0..IDLE_SAMPLE_COUNT {
        match idle_sampler.sample_once(stack, scale_str, &idle_phase) {
            Ok(batch) => idle_samples.extend(batch),
            Err(err) => tracing::warn!(error = %err, "idle sample failed"),
        }
        if sample_idx + 1 < IDLE_SAMPLE_COUNT {
            tokio::time::sleep(sample_interval).await;
        }
    }
    resources.extend(idle_samples.clone());

    // Step 2.6 & 2.7: Run 1 cold round + warm_rounds warm rounds with 1-second sampling.
    on_progress(&format!(
        "  Step 6-7/8: Executing 1 cold + {} warm rounds (22 queries/round)...",
        prepared.profile.warm_rounds
    ));
    let queries_dir = prepared
        .repo_root
        .join("bench")
        .join("queries")
        .join("tpch");
    let query_timeout = Duration::from_secs(prepared.profile.query_timeout_secs);
    let mut round_samples_list: Vec<Vec<ResourceSample>> =
        Vec::with_capacity(run.scheduled.round_queries.len());

    match stack {
        StackKind::R | StackKind::M => {
            let ctx = match rdl_sql::connect(&run.config).await {
                Ok(ctx) => ctx,
                Err(err) => {
                    let _ = guard.down();
                    return failed_startup(
                        stack,
                        config,
                        scale_str,
                        format!("DataFusion connect after seeding failed: {err}"),
                        queries,
                        resources,
                        diagnostics,
                    );
                }
            };

            for (round_idx, query_ids) in run.scheduled.round_queries.iter().enumerate() {
                let round_u32 = round_idx as u32;
                let phase_name = if round_u32 == 0 {
                    phase_label(config, "cold")
                } else {
                    phase_label(config, "warm")
                };
                on_progress(&format!(
                    "    Round {round_u32}/{} ({phase_name})...",
                    prepared.profile.warm_rounds
                ));

                let round_sampler =
                    ResourceSampler::new(sampler_kind, container_targets.clone(), true);
                let handle = PhaseSamplingHandle::start(
                    round_sampler,
                    stack,
                    scale_str.to_owned(),
                    phase_name,
                    sample_interval,
                );

                for &qid in query_ids {
                    let record = run_datafusion_query(
                        &ctx,
                        &queries_dir,
                        stack,
                        config,
                        scale_str,
                        round_u32,
                        qid,
                        query_timeout,
                        expected_answers,
                        &mut captured_baseline,
                        &mut diagnostics,
                    )
                    .await;
                    queries.push(record);
                }

                let round_samples = handle.stop().await;
                resources.extend(round_samples.clone());
                round_samples_list.push(round_samples);
            }
        }
        StackKind::J => {
            let mut spark_session: Option<SparkSession> = None;

            for (round_idx, query_ids) in run.scheduled.round_queries.iter().enumerate() {
                let round_u32 = round_idx as u32;
                let phase_name = if round_u32 == 0 {
                    phase_label(config, "cold")
                } else {
                    phase_label(config, "warm")
                };
                on_progress(&format!(
                    "    Round {round_u32}/{} ({phase_name})...",
                    prepared.profile.warm_rounds
                ));

                let round_sampler =
                    ResourceSampler::new(sampler_kind, container_targets.clone(), false);
                let handle = PhaseSamplingHandle::start(
                    round_sampler,
                    stack,
                    scale_str.to_owned(),
                    phase_name,
                    sample_interval,
                );

                // Ensure persistent Spark session is running (started once at round 0, reused across warm rounds).
                if spark_session.is_none() {
                    match start_j_query_session(
                        prepared,
                        run,
                        &extra_spark_confs,
                        round_u32,
                        &mut queries,
                        &mut diagnostics,
                    )
                    .await
                    {
                        Some(session) => spark_session = Some(session),
                        None => {
                            let round_samples = handle.stop().await;
                            resources.extend(round_samples.clone());
                            round_samples_list.push(round_samples);
                            for &qid in query_ids {
                                let qname = format!("q{qid:02}");
                                queries.push(QueryRecord {
                                    stack: stack.as_str().to_owned(),
                                    config: config.as_str().to_owned(),
                                    scale: scale_str.to_owned(),
                                    round: round_u32,
                                    query: qname,
                                    status: "FAIL".into(),
                                    plan_ms: None,
                                    exec_ms: None,
                                    wall_ms: None,
                                });
                            }
                            continue;
                        }
                    }
                }

                for &qid in query_ids {
                    if spark_session.is_none() {
                        spark_session = start_j_query_session(
                            prepared,
                            run,
                            &extra_spark_confs,
                            round_u32,
                            &mut queries,
                            &mut diagnostics,
                        )
                        .await;
                    }
                    let Some(session) = spark_session.as_mut() else {
                        let qname = format!("q{qid:02}");
                        queries.push(QueryRecord {
                            stack: stack.as_str().to_owned(),
                            config: config.as_str().to_owned(),
                            scale: scale_str.to_owned(),
                            round: round_u32,
                            query: qname,
                            status: "FAIL".into(),
                            plan_ms: None,
                            exec_ms: None,
                            wall_ms: None,
                        });
                        continue;
                    };

                    let (record, session_broken) = run_spark_query(
                        session,
                        &queries_dir,
                        stack,
                        config,
                        scale_str,
                        round_u32,
                        qid,
                        query_timeout,
                        expected_answers,
                        &mut captured_baseline,
                        &mut diagnostics,
                    )
                    .await;
                    queries.push(record);

                    if session_broken && let Some(broken) = spark_session.take() {
                        broken.close().await;
                    }
                }

                let round_samples = handle.stop().await;
                resources.extend(round_samples.clone());
                round_samples_list.push(round_samples);
            }

            if let Some(session) = spark_session {
                session.close().await;
            }
        }
    }

    // Step 2.8: Collect runtime Docker image sizes & IDs.
    on_progress("  Step 8/8: Inspecting Docker image sizes and tearing down...");
    let (image_records, image_total_bytes) = match prepared.locked_images.runtime_images_for(stack)
    {
        Ok(refs) => {
            let (recs, total) = inspect_images(&refs);
            (Some(recs), total)
        }
        Err(_) => (None, None),
    };

    if let Err(err) = guard.down() {
        tracing::warn!(error = %err, "teardown docker compose down -v failed");
    }

    let summary = compute_summary_row(&RunSummaryInput {
        stack: stack.as_str(),
        config: config.as_str(),
        scale: scale_str,
        startup_failed: false,
        cold_start_ms: Some(cold_start_ms),
        seed_ms: Some(seed_ms),
        image_total_bytes,
        queries: &queries,
        idle_samples: &idle_samples,
        round_samples: &round_samples_list,
    });

    SingleRunOutput {
        queries,
        resources,
        summary,
        diagnostics,
        sampler_used: Some(sampler_kind),
        image_records,
        captured_baseline,
    }
}

async fn start_j_query_session(
    prepared: &PreparedBench,
    run: &PreparedRun,
    extra_spark_confs: &[String],
    round: u32,
    queries: &mut Vec<QueryRecord>,
    diagnostics: &mut Vec<DiagnosticEvent>,
) -> Option<SparkSession> {
    let stack = run.scheduled.stack;
    let config = run.scheduled.config;
    let scale = run.scheduled.scale.as_str();

    match SparkSession::start(
        &prepared.repo_root,
        &run.compose_project,
        &run.env_path,
        &run.limits_path,
        config,
        extra_spark_confs,
        Duration::from_secs(180),
    )
    .await
    {
        Ok(mut session) => {
            let start_ms = session.session_start_ms;
            if let Err(err) = session
                .execute("USE hms.demo", Duration::from_secs(60))
                .await
            {
                diagnostics.push(DiagnosticEvent {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale.to_owned(),
                    round,
                    query: "session_start".into(),
                    status: "FAIL".into(),
                    detail: format!("USE hms.demo failed: {err}"),
                });
                queries.push(QueryRecord {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale.to_owned(),
                    round,
                    query: "session_start".into(),
                    status: "FAIL".into(),
                    plan_ms: None,
                    exec_ms: None,
                    wall_ms: Some(start_ms),
                });
                session.close().await;
                return None;
            }
            queries.push(QueryRecord {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale.to_owned(),
                round,
                query: "session_start".into(),
                status: "OK".into(),
                plan_ms: None,
                exec_ms: Some(start_ms),
                wall_ms: Some(start_ms),
            });
            Some(session)
        }
        Err(err) => {
            diagnostics.push(DiagnosticEvent {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale.to_owned(),
                round,
                query: "session_start".into(),
                status: "FAIL".into(),
                detail: err.to_string(),
            });
            queries.push(QueryRecord {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale.to_owned(),
                round,
                query: "session_start".into(),
                status: "FAIL".into(),
                plan_ms: None,
                exec_ms: None,
                wall_ms: None,
            });
            None
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_datafusion_query(
    ctx: &rdl_sql::SessionContext,
    queries_dir: &Path,
    stack: StackKind,
    config: StackConfig,
    scale_str: &str,
    round: u32,
    qid: u8,
    timeout: Duration,
    expected_answers: Option<&BTreeMap<u8, ResultSet>>,
    captured_baseline: &mut BTreeMap<u8, ResultSet>,
    diagnostics: &mut Vec<DiagnosticEvent>,
) -> QueryRecord {
    let query = match query_by_id(qid) {
        Ok(q) => q,
        Err(err) => {
            diagnostics.push(DiagnosticEvent {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: format!("q{qid:02}"),
                status: "FAIL".into(),
                detail: err.to_string(),
            });
            return QueryRecord {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: format!("q{qid:02}"),
                status: "FAIL".into(),
                plan_ms: None,
                exec_ms: None,
                wall_ms: None,
            };
        }
    };
    let sql = match load_query_sql(queries_dir, query) {
        Ok(s) => s,
        Err(err) => {
            diagnostics.push(DiagnosticEvent {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: query.name.to_owned(),
                status: "FAIL".into(),
                detail: err.to_string(),
            });
            return QueryRecord {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: query.name.to_owned(),
                status: "FAIL".into(),
                plan_ms: None,
                exec_ms: None,
                wall_ms: None,
            };
        }
    };

    let wall_t0 = Instant::now();
    let outcome = tokio::time::timeout(timeout, rdl_sql::run_query(ctx, &sql)).await;
    let wall_ms = wall_t0.elapsed().as_secs_f64() * 1_000.0;

    match outcome {
        Err(_) => {
            let detail = format!("timed out after {}s", timeout.as_secs());
            diagnostics.push(DiagnosticEvent {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: query.name.to_owned(),
                status: "FAIL".into(),
                detail,
            });
            QueryRecord {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: query.name.to_owned(),
                status: "FAIL".into(),
                plan_ms: None,
                exec_ms: None,
                wall_ms: Some(wall_ms),
            }
        }
        Ok(Err(err)) => {
            diagnostics.push(DiagnosticEvent {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: query.name.to_owned(),
                status: "FAIL".into(),
                detail: err.to_string(),
            });
            QueryRecord {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: query.name.to_owned(),
                status: "FAIL".into(),
                plan_ms: None,
                exec_ms: None,
                wall_ms: Some(wall_ms),
            }
        }
        Ok(Ok(res)) => {
            let status = match from_arrow_batches(&res.batches) {
                Ok(actual) => {
                    let expected = expected_answers
                        .and_then(|map| map.get(&qid))
                        .or_else(|| captured_baseline.get(&qid));
                    if let Some(exp) = expected {
                        compare_results(exp, &actual, query.order)
                    } else {
                        captured_baseline.insert(qid, actual);
                        QueryStatus::Match
                    }
                }
                Err(err) => QueryStatus::Fail {
                    error: err.to_string(),
                },
            };
            if !status.is_match() {
                diagnostics.push(DiagnosticEvent {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round,
                    query: query.name.to_owned(),
                    status: status.label().to_owned(),
                    detail: status.to_string(),
                });
            }
            QueryRecord {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: query.name.to_owned(),
                status: status.label().to_owned(),
                plan_ms: Some(res.plan_ms),
                exec_ms: Some(res.exec_ms),
                wall_ms: Some(wall_ms),
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_spark_query(
    session: &mut SparkSession,
    queries_dir: &Path,
    stack: StackKind,
    config: StackConfig,
    scale_str: &str,
    round: u32,
    qid: u8,
    timeout: Duration,
    expected_answers: Option<&BTreeMap<u8, ResultSet>>,
    captured_baseline: &mut BTreeMap<u8, ResultSet>,
    diagnostics: &mut Vec<DiagnosticEvent>,
) -> (QueryRecord, bool) {
    let query = match query_by_id(qid) {
        Ok(q) => q,
        Err(_) => {
            return (
                QueryRecord {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round,
                    query: format!("q{qid:02}"),
                    status: "FAIL".into(),
                    plan_ms: None,
                    exec_ms: None,
                    wall_ms: None,
                },
                false,
            );
        }
    };
    let sql = match load_query_sql(queries_dir, query) {
        Ok(s) => s,
        Err(err) => {
            diagnostics.push(DiagnosticEvent {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: query.name.to_owned(),
                status: "FAIL".into(),
                detail: err.to_string(),
            });
            return (
                QueryRecord {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round,
                    query: query.name.to_owned(),
                    status: "FAIL".into(),
                    plan_ms: None,
                    exec_ms: None,
                    wall_ms: None,
                },
                false,
            );
        }
    };

    let wall_t0 = Instant::now();
    match session.execute(&sql, timeout).await {
        Err(err) => {
            let wall_ms = wall_t0.elapsed().as_secs_f64() * 1_000.0;
            let detail = err.to_string();
            let broken = detail.contains("timed out")
                || detail.contains("exited unexpectedly")
                || detail.contains("failed writing")
                || detail.contains("failed reading")
                || detail.contains("OutOfMemoryError");
            diagnostics.push(DiagnosticEvent {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round,
                query: query.name.to_owned(),
                status: "FAIL".into(),
                detail,
            });
            (
                QueryRecord {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round,
                    query: query.name.to_owned(),
                    status: "FAIL".into(),
                    plan_ms: None,
                    exec_ms: None,
                    wall_ms: Some(wall_ms),
                },
                broken,
            )
        }
        Ok(out) => {
            let status = match from_spark_tsv(&out.tsv, query.columns, false) {
                Ok(actual) => {
                    let expected = expected_answers
                        .and_then(|map| map.get(&qid))
                        .or_else(|| captured_baseline.get(&qid));
                    if let Some(exp) = expected {
                        compare_results(exp, &actual, query.order)
                    } else {
                        captured_baseline.insert(qid, actual);
                        QueryStatus::Match
                    }
                }
                Err(err) => QueryStatus::Fail {
                    error: err.to_string(),
                },
            };
            if !status.is_match() {
                diagnostics.push(DiagnosticEvent {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round,
                    query: query.name.to_owned(),
                    status: status.label().to_owned(),
                    detail: status.to_string(),
                });
            }
            (
                QueryRecord {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round,
                    query: query.name.to_owned(),
                    status: status.label().to_owned(),
                    plan_ms: None,
                    exec_ms: Some(out.exec_ms),
                    wall_ms: Some(out.wall_ms),
                },
                false,
            )
        }
    }
}

fn failed_startup(
    stack: StackKind,
    config: StackConfig,
    scale_str: &str,
    reason: String,
    mut queries: Vec<QueryRecord>,
    resources: Vec<ResourceSample>,
    mut diagnostics: Vec<DiagnosticEvent>,
) -> SingleRunOutput {
    diagnostics.push(DiagnosticEvent {
        stack: stack.as_str().to_owned(),
        config: config.as_str().to_owned(),
        scale: scale_str.to_owned(),
        round: 0,
        query: "stack_start".into(),
        status: "FAIL".into(),
        detail: reason,
    });
    queries.push(QueryRecord {
        stack: stack.as_str().to_owned(),
        config: config.as_str().to_owned(),
        scale: scale_str.to_owned(),
        round: 0,
        query: "stack_start".into(),
        status: "FAIL".into(),
        plan_ms: None,
        exec_ms: None,
        wall_ms: None,
    });
    let summary = compute_summary_row(&RunSummaryInput {
        stack: stack.as_str(),
        config: config.as_str(),
        scale: scale_str,
        startup_failed: true,
        cold_start_ms: None,
        seed_ms: None,
        image_total_bytes: None,
        queries: &queries,
        idle_samples: &[],
        round_samples: &[],
    });
    SingleRunOutput {
        queries,
        resources,
        summary,
        diagnostics,
        sampler_used: None,
        image_records: None,
        captured_baseline: BTreeMap::new(),
    }
}

async fn run_rdl_init_steps(config: &Config, health: &S3HealthPath) -> Result<(), BenchError> {
    rdl_init::step_buckets_with_health(config, health).await?;
    rdl_init::step_bootstrap(config).await?;
    rdl_init::step_warehouse(config).await?;
    rdl_init::step_namespace(config).await?;
    Ok(())
}

/// Seed TPC-H tables via `rdl seed` subprocess when running from the CLI binary (so loader
/// allocations are immediately returned to the OS), falling back to direct `rdl_loader::write_tpch`.
async fn seed_lakekeeper_stack(repo_root: &Path, run: &PreparedRun) -> Result<(), BenchError> {
    if let Ok(exe) = env::current_exe()
        && exe
            .file_stem()
            .and_then(|s| s.to_str())
            .is_some_and(|stem| stem == "rdl" || stem == "rustdatalake")
    {
        let mut cmd = tokio::process::Command::new(exe);
        cmd.current_dir(repo_root)
            .env("RDL_ENV_FILE", &run.env_path)
            .args(["seed", "tpch-sf1", "--scale", &run.scale.to_string()]);
        for key in OVERRIDDEN_ENV_KEYS {
            if key != "RDL_ENV_FILE" {
                cmd.env_remove(key);
            }
        }
        let output = cmd.output().await.map_err(|source| BenchError::Command {
            command: "rdl seed".into(),
            message: source.to_string(),
        })?;
        if !output.status.success() {
            return Err(BenchError::Command {
                command: "rdl seed".into(),
                message: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }
        return Ok(());
    }

    rdl_loader::write_tpch(
        &run.config,
        run.scale,
        &run.config.namespace,
        WriteOptions::default(),
    )
    .await?;
    Ok(())
}

#[derive(Deserialize)]
struct WarehousesResponse {
    warehouses: Vec<WarehouseEntry>,
}

#[derive(Deserialize)]
struct WarehouseEntry {
    #[serde(rename = "warehouse-id")]
    warehouse_id: String,
    name: String,
}

#[derive(Deserialize)]
struct TableMetadataResponse {
    #[serde(rename = "metadata-location")]
    metadata_location: String,
}

/// Seed Stack J using the exact T13 data-consistency workflow:
/// temporary Lakekeeper (`--profile seed`) -> `rdl init` -> `rdl seed` -> extract 8 metadata
/// locations -> stop & remove temporary Lakekeeper -> Spark `CALL hms.system.register_table`.
async fn seed_stack_j(
    repo_root: &Path,
    guard: &ComposeGuard,
    run: &PreparedRun,
    extra_spark_confs: &[String],
) -> Result<(), BenchError> {
    // 1. Start temporary Lakekeeper under `--profile seed`.
    guard.compose_with_profiles(
        &["seed"],
        &[
            "up",
            "-d",
            "--no-build",
            "--wait",
            "--wait-timeout",
            "120",
            "lakekeeper",
        ],
    )?;

    // 2. Initialize temporary Lakekeeper (using rdl-init with MinIO health path) and seed tables.
    let metadata_locations: Result<Vec<(&'static str, String)>, BenchError> = async {
        run_rdl_init_steps(&run.config, &S3HealthPath::Minio).await?;
        seed_lakekeeper_stack(repo_root, run).await?;

        let base = run.config.lakekeeper_url.as_str().trim_end_matches('/');
        let warehouses_url = format!("{base}/management/v1/warehouse");
        let wh_resp: WarehousesResponse = run
            .config
            .http()
            .get(&warehouses_url)
            .send()
            .await
            .map_err(|source| BenchError::Http {
                url: warehouses_url.clone(),
                source,
            })?
            .error_for_status()
            .map_err(|source| BenchError::Http {
                url: warehouses_url.clone(),
                source,
            })?
            .json()
            .await
            .map_err(|source| BenchError::Http {
                url: warehouses_url,
                source,
            })?;

        let wh_id = wh_resp
            .warehouses
            .into_iter()
            .find(|w| w.name == run.config.warehouse)
            .map(|w| w.warehouse_id)
            .ok_or_else(|| {
                BenchError::Config(format!(
                    "temporary Lakekeeper warehouse `{}` not found",
                    run.config.warehouse
                ))
            })?;

        let mut locs = Vec::with_capacity(TPCH_TABLE_NAMES.len());
        for tbl in TPCH_TABLE_NAMES {
            let table_url = format!(
                "{base}/catalog/v1/{wh_id}/namespaces/{}/tables/{tbl}",
                run.config.namespace
            );
            let meta: TableMetadataResponse = run
                .config
                .http()
                .get(&table_url)
                .send()
                .await
                .map_err(|source| BenchError::Http {
                    url: table_url.clone(),
                    source,
                })?
                .error_for_status()
                .map_err(|source| BenchError::Http {
                    url: table_url.clone(),
                    source,
                })?
                .json()
                .await
                .map_err(|source| BenchError::Http {
                    url: table_url,
                    source,
                })?;
            locs.push((tbl, meta.metadata_location));
        }
        Ok(locs)
    }
    .await;

    // 3. Always stop & remove temporary Lakekeeper before proceeding.
    let _ = guard.compose_with_profiles(&["seed"], &["stop", "lakekeeper"]);
    let _ =
        guard.compose_with_profiles(&["seed"], &["rm", "-f", "lakekeeper", "lakekeeper-migrate"]);

    let locations = metadata_locations?;

    // 4. Register all 8 Iceberg tables into Hive Metastore using Spark 4.1.
    let mut reg_session = SparkSession::start(
        repo_root,
        &run.compose_project,
        &run.env_path,
        &run.limits_path,
        StackConfig::Default,
        extra_spark_confs,
        Duration::from_secs(180),
    )
    .await?;

    let reg_res: Result<(), BenchError> = async {
        reg_session
            .execute(
                "CREATE NAMESPACE IF NOT EXISTS hms.demo",
                Duration::from_secs(60),
            )
            .await?;
        reg_session
            .execute("USE hms.demo", Duration::from_secs(60))
            .await?;
        for (tbl, loc) in locations {
            let escaped_loc = loc.replace('\'', "''");
            let sql = format!(
                "CALL hms.system.register_table(table => 'hms.demo.{tbl}', metadata_file => '{escaped_loc}')"
            );
            reg_session.execute(&sql, Duration::from_secs(60)).await?;
        }
        Ok(())
    }
    .await;

    reg_session.close().await;
    reg_res
}

async fn load_sf1_answers(repo_root: &Path) -> Result<BTreeMap<u8, ResultSet>, BenchError> {
    let answers_dir = default_answers_dir(repo_root);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|source| BenchError::Http {
            url: "https://raw.githubusercontent.com".into(),
            source,
        })?;
    let mut map = BTreeMap::new();
    for query in &TPCH_QUERIES {
        let text = ensure_sf1_answer_with_client(&client, &answers_dir, query).await?;
        let rs = from_tpch_answer(&text, query.columns)?;
        map.insert(query.id, rs);
    }
    Ok(map)
}

fn load_external_answers(dir: &Path) -> Result<BTreeMap<u8, ResultSet>, BenchError> {
    let mut map = BTreeMap::new();
    for query in &TPCH_QUERIES {
        let path = dir.join(query.answer_filename);
        let text = fs::read_to_string(&path).map_err(|source| BenchError::Io { path, source })?;
        let rs = from_tpch_answer(&text, query.columns)?;
        map.insert(query.id, rs);
    }
    Ok(map)
}

fn compose_file_for(stack: StackKind) -> &'static str {
    match stack {
        StackKind::R => "deploy/compose.yaml",
        StackKind::M => "bench/stacks/m/compose.yaml",
        StackKind::J => "bench/stacks/j/compose.yaml",
    }
}

fn phase_label(config: StackConfig, phase: &str) -> String {
    match config {
        StackConfig::Default => phase.to_owned(),
        StackConfig::Tuned => format!("tuned:{phase}"),
    }
}

fn cloud_spark_tuned_overrides(profile: &BenchProfile) -> Vec<String> {
    if profile.name == "cloud" {
        vec![
            "spark.driver.memory=14g".into(),
            "spark.executor.memory=14g".into(),
            "spark.sql.shuffle.partitions=32".into(),
        ]
    } else {
        Vec::new()
    }
}

fn spark_confs_for(profile: &BenchProfile, config: StackConfig) -> Vec<String> {
    match config {
        StackConfig::Default => Vec::new(),
        StackConfig::Tuned => cloud_spark_tuned_overrides(profile),
    }
}

fn write_stack_env(
    env_path: &Path,
    stack: StackKind,
    locked: &LockedImages,
) -> Result<(), BenchError> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(env_path).map_err(|source| BenchError::Io {
        path: env_path.to_path_buf(),
        source,
    })?;

    for (env_key, image) in locked.env_pairs_for(stack)? {
        writeln!(file, "{env_key}={image}").map_err(|source| BenchError::Io {
            path: env_path.to_path_buf(),
            source,
        })?;
    }

    let pg_password = random_hex(24)?;
    let enc_key = random_hex(24)?;
    let s3_access = format!("rdl{}", random_hex(8)?);
    let s3_secret = random_hex(20)?;

    let (s3_endpoint, wh_s3_endpoint, lk_url, health_path) = match stack {
        StackKind::R => (
            "http://127.0.0.1:9000",
            "http://rustfs:9000",
            "http://127.0.0.1:8181",
            "/health/ready",
        ),
        StackKind::M => (
            "http://127.0.0.1:19000",
            "http://minio:9000",
            "http://127.0.0.1:18181",
            "/minio/health/ready",
        ),
        StackKind::J => (
            "http://127.0.0.1:29000",
            "http://minio:9000",
            "http://127.0.0.1:28181",
            "/minio/health/ready",
        ),
    };

    let body = format!(
        "POSTGRES_USER=rdl_bench\n\
         POSTGRES_PASSWORD={pg_password}\n\
         LAKEKEEPER__PG_ENCRYPTION_KEY={enc_key}\n\
         RUSTFS_ACCESS_KEY={s3_access}\n\
         RUSTFS_SECRET_KEY={s3_secret}\n\
         MINIO_ROOT_USER={s3_access}\n\
         MINIO_ROOT_PASSWORD={s3_secret}\n\
         RDL_S3_ENDPOINT={s3_endpoint}\n\
         RDL_WAREHOUSE_S3_ENDPOINT={wh_s3_endpoint}\n\
         RDL_LAKEKEEPER_URL={lk_url}\n\
         RDL_S3_HEALTH_PATH={health_path}\n\
         RDL_WAREHOUSE=lake\n\
         RDL_NAMESPACE=demo\n"
    );
    file.write_all(body.as_bytes())
        .map_err(|source| BenchError::Io {
            path: env_path.to_path_buf(),
            source,
        })?;
    Ok(())
}

fn random_hex(num_bytes: usize) -> Result<String, BenchError> {
    let mut buf = vec![0u8; num_bytes];
    getrandom::fill(&mut buf).map_err(|e| BenchError::Config(format!("CSPRNG failed: {e}")))?;
    Ok(hex::encode(buf))
}

fn load_config_from_env_file_single_threaded(env_path: &Path) -> Result<Config, BenchError> {
    let saved: Vec<(&'static str, Option<std::ffi::OsString>)> = OVERRIDDEN_ENV_KEYS
        .iter()
        .map(|&key| (key, env::var_os(key)))
        .collect();

    // SAFETY: Caller guarantees single-threaded execution before Tokio runtime startup.
    unsafe {
        for &key in &OVERRIDDEN_ENV_KEYS {
            env::remove_var(key);
        }
        env::set_var("RDL_ENV_FILE", env_path);
    }

    let result = Config::from_env().map_err(|e| BenchError::Config(e.to_string()));

    // SAFETY: Still single-threaded; restoring original process environment.
    unsafe {
        for (key, value) in saved {
            match value {
                Some(v) => env::set_var(key, v),
                None => env::remove_var(key),
            }
        }
    }

    result
}

struct ComposeGuard {
    repo_root: PathBuf,
    compose_file: String,
    env_path: PathBuf,
    limits_path: PathBuf,
    project: String,
    include_seed_profile: bool,
    active: bool,
}

impl ComposeGuard {
    fn compose(&self, args: &[&str]) -> Result<(), BenchError> {
        self.compose_with_profiles(&[], args)
    }

    fn compose_with_profiles(&self, profiles: &[&str], args: &[&str]) -> Result<(), BenchError> {
        let mut cmd = Command::new("docker");
        cmd.current_dir(&self.repo_root)
            .args(["compose", "--env-file"])
            .arg(&self.env_path)
            .args(["-p", &self.project, "-f", &self.compose_file, "-f"])
            .arg(&self.limits_path);
        for profile in profiles {
            cmd.args(["--profile", profile]);
        }
        cmd.args(args);
        for key in OVERRIDDEN_ENV_KEYS {
            cmd.env_remove(key);
        }
        let output = cmd.output().map_err(|source| BenchError::Command {
            command: format!("docker compose {args:?}"),
            message: source.to_string(),
        })?;
        if !output.status.success() {
            return Err(BenchError::Command {
                command: format!("docker compose {args:?}"),
                message: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }
        Ok(())
    }

    fn down(&mut self) -> Result<(), BenchError> {
        self.active = false;
        let profiles: &[&str] = if self.include_seed_profile {
            &["seed"]
        } else {
            &[]
        };
        self.compose_with_profiles(profiles, &["down", "-v", "--remove-orphans"])
    }
}

impl Drop for ComposeGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = self.down();
        }
    }
}
