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
use tokio::io::{AsyncBufReadExt, BufReader};

mod bank_run;

use crate::{
    BenchError,
    adapter::{from_spark_tsv, from_tpch_answer},
    compare::{QueryStatus, ResultSet, compare_results},
    manifest::{
        DataFusionObservation, DataFusionRuntimeInfo, DiagnosticEvent, ImageRecord, Manifest,
        RawOutputRecord, SeedingExecutionInfo, StackJTimingInfo, collect_git_info,
        collect_machine_info, inspect_images_compressed, load_maven_coords_from_project,
    },
    plan::{BenchPlan, ScheduledRun, StackConfig, StackKind, StackSelection},
    profile::BenchProfile,
    sampler::{
        ContainerTarget, PhaseSamplingHandle, ResourceSample, ResourceSampler, SamplerKind,
        discover_container_by_name, discover_containers, is_cgroup_v2_available,
        read_cgroup_limits, sampler_kind_for,
    },
    spark::{FilteredSparkLine, SparkSession},
    summary::{
        QueryRecord, RunSummaryInput, SummaryRow, compute_summary_row, write_queries_csv,
        write_resources_csv, write_summary_csv,
    },
    tpch::{
        TPCH_QUERIES, default_answers_dir, ensure_sf1_answer_with_client, load_query_sql,
        query_by_id,
    },
    versions::LockedImages,
    worker::{
        WorkerContainerSpec, WorkerEvent, WorkerRoundPlan, WorkerSchedule, remove_worker_container,
        spawn_worker_container, worker_container_name,
    },
    workload::Workload,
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
    /// Workload to run (`tpch` by default).
    pub workload: Workload,
    /// Override the profile's `scales` (e.g. `--scale 10`).
    pub scales_override: Option<Vec<String>>,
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
    pub rdl_binary_path: PathBuf,
    pub rdl_binary_bytes: Option<u64>,
    pub runs: Vec<PreparedRun>,
    pub workload: Workload,
    temp_root: PathBuf,
}

impl Drop for PreparedBench {
    fn drop(&mut self) {
        if let Err(err) = fs::remove_dir_all(&self.temp_root) {
            tracing::warn!(
                path = %self.temp_root.display(),
                error = %err,
                "failed removing temporary bench dir"
            );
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
    if let Some(scales) = &options.scales_override {
        profile.scales = scales.clone();
    }
    if let Some(idle_secs) = options.idle_wait_override_secs {
        profile.idle_wait_secs = idle_secs;
    }
    profile.validate()?;

    let locked_images = LockedImages::load_from_project(&options.repo_root)?;
    // Eagerly validate `rdl_runtime` exists and is digest-pinned.
    let _ = locked_images.rdl_runtime_image()?;

    let scales = profile.parsed_scales()?;
    let mut plan = BenchPlan::generate_for(
        profile.seed,
        &scales,
        options.selection,
        profile.warm_rounds,
        options.workload,
    );
    bank_run::apply_run_filters(&mut plan, options.workload)?;
    if plan.runs.is_empty() {
        return Err(BenchError::Config(
            "no benchmark runs left after filters".into(),
        ));
    }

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

    let rdl_binary_path = env::current_exe()
        .and_then(|p| p.canonicalize())
        .map_err(|source| BenchError::Io {
            path: PathBuf::from("<current_exe>"),
            source,
        })?;
    let rdl_binary_bytes = fs::metadata(&rdl_binary_path).ok().map(|m| m.len());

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
        rdl_binary_path,
        rdl_binary_bytes,
        runs,
        workload: options.workload,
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
    let mut raw_outputs: Vec<RawOutputRecord> = Vec::new();
    let mut inspected_images: BTreeMap<String, Vec<ImageRecord>> = BTreeMap::new();
    let mut datafusion_observations: Vec<DataFusionObservation> = Vec::new();
    let mut answer_verification: BTreeMap<String, String> = BTreeMap::new();
    let mut cross_stack_baselines: BTreeMap<String, BTreeMap<u8, ResultSet>> = BTreeMap::new();
    let mut bank_baselines: BTreeMap<(String, u32), BTreeMap<u8, ResultSet>> = BTreeMap::new();
    let mut bank_state = crate::bank::BankManifest::new(prepared);
    if prepared.workload == Workload::Bank
        && let Some(dir) = env::var_os(bank_run::BANK_ANSWERS_ENV).filter(|v| !v.is_empty())
    {
        let dir = PathBuf::from(dir);
        on_progress(&format!(
            "Loading bank comparison baselines from {}...",
            dir.display()
        ));
        bank_run::load_answers(&dir, &mut bank_baselines, &mut bank_state)?;
    }
    let mut active_sampler = if is_cgroup_v2_available() {
        SamplerKind::CgroupV2
    } else {
        SamplerKind::DockerStats
    };

    let (git_commit, git_dirty) = collect_git_info(&prepared.repo_root);
    let machine = collect_machine_info();

    // Load SF1 answers up front if any run uses Scale::Sf1.
    let mut sf1_answers: Option<BTreeMap<u8, ResultSet>> = None;
    if prepared.workload == Workload::Tpch && prepared.runs.iter().any(|r| r.scale == Scale::Sf1) {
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

        let scale_answers = if prepared.workload == Workload::Bank {
            None
        } else if run.scale == Scale::Sf1 {
            sf1_answers.as_ref()
        } else {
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

        let single = execute_single_run(
            prepared,
            run,
            scale_answers,
            &bank_baselines,
            &mut on_progress,
        )
        .await;

        if let Some(sampler_used) = single.sampler_used {
            active_sampler = sampler_used;
        }
        if let Some(bank_out) = &single.bank {
            bank_state.absorb(run, bank_out, &single.bank_seed, &mut bank_baselines);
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
        if let Some(obs) = single.datafusion_observation {
            datafusion_observations.push(obs);
        }

        all_queries.extend(single.queries);
        all_resources.extend(single.resources);
        diagnostics.extend(single.diagnostics);
        raw_outputs.extend(single.raw_outputs);
        summary_rows.push(single.summary);

        bank_state.write_csvs(&prepared.output_dir)?;
        if prepared.workload == Workload::Bank {
            bank_run::save_answers(&prepared.output_dir, &bank_baselines, &bank_state)?;
        }
        // Persist incrementally after each run so completed stack outputs are never lost.
        persist_outputs(
            prepared,
            &all_queries,
            &all_resources,
            &summary_rows,
            &diagnostics,
            &raw_outputs,
            active_sampler,
            &answer_verification,
            &inspected_images,
            &datafusion_observations,
            &git_commit,
            git_dirty,
            &machine,
            &bank_state,
        )?;
    }

    persist_outputs(
        prepared,
        &all_queries,
        &all_resources,
        &summary_rows,
        &diagnostics,
        &raw_outputs,
        active_sampler,
        &answer_verification,
        &inspected_images,
        &datafusion_observations,
        &git_commit,
        git_dirty,
        &machine,
        &bank_state,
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
    raw_outputs: &[RawOutputRecord],
    sampler: SamplerKind,
    answer_verification: &BTreeMap<String, String>,
    inspected_images: &BTreeMap<String, Vec<ImageRecord>>,
    datafusion_observations: &[DataFusionObservation],
    git_commit: &str,
    git_dirty: Option<bool>,
    machine: &crate::manifest::MachineInfo,
    bank_state: &crate::bank::BankManifest,
) -> Result<(), BenchError> {
    write_queries_csv(&prepared.output_dir.join("queries.csv"), queries)?;
    write_resources_csv(&prepared.output_dir.join("resources.csv"), resources)?;
    write_summary_csv(&prepared.output_dir.join("summary.csv"), summary_rows)?;

    let cloud_overrides = cloud_spark_tuned_overrides(&prepared.profile);
    let runtime_image = prepared
        .locked_images
        .rdl_runtime_image()
        .unwrap_or("unknown")
        .to_owned();
    let rdl_binary_build_profile = if cfg!(debug_assertions) {
        "debug".to_owned()
    } else {
        "release".to_owned()
    };
    let spark_cores_desc = if prepared.profile.name == "cloud" {
        "spark.master=local[*] (driver and executor share the local JVM inside the Spark container bounded by cgroup cpus limit); default shuffle partitions=200, tuned=32".to_owned()
    } else {
        "spark.master=local[*] (driver and executor share the local JVM inside the Spark container bounded by cgroup cpus limit); default shuffle partitions=200, tuned=16".to_owned()
    };

    let manifest = Manifest {
        timestamp_utc: prepared.timestamp_utc.clone(),
        git_commit: git_commit.to_owned(),
        git_dirty,
        seed: prepared.profile.seed,
        sampler,
        network_comparison: "DataFusion worker container uses --network host; Spark runs on Compose bridge network (rdl-j).".into(),
        answer_verification: answer_verification.clone(),
        profile: {
            let mut profile = prepared.profile.clone();
            if prepared.workload == Workload::Tpch {
                profile.bank = None;
            }
            profile
        },
        service_limits: prepared.profile.limits.stacks.clone(),
        datafusion_runtime: DataFusionRuntimeInfo {
            enforcement: "docker run --rm --cpus <cpus> --memory <mb>m --memory-swap <mb>m --network host (rdl bench-worker inside rdl_runtime container, sampled via container cgroup v2 as container=rdl-datafusion; bench parent process excluded)".into(),
            network_mode: "host".into(),
            runtime_image,
            rdl_binary_bytes: prepared.rdl_binary_bytes,
            rdl_binary_build_profile,
            included_in_rm_image_total: true,
            observations: datafusion_observations.to_vec(),
        },
        stack_j_timing: StackJTimingInfo {
            mode: "persistent-spark-sql-session".into(),
            network_mode: "compose".into(),
            driver_and_executor_cores: spark_cores_desc,
            description: "Single long-lived spark-sql JVM session inside the Spark container executes all queries sequentially; exec_ms measures per-query execution via Spark 'Time taken:' excluding JVM startup, while session_start is recorded separately in queries.csv and included in cold_start_ms.".into(),
            default_conf: "bench/stacks/j/conf/default.conf".into(),
            tuned_conf: "bench/stacks/j/conf/tuned.conf".into(),
            cloud_tuned_overrides: cloud_overrides,
        },
        seeding_execution: SeedingExecutionInfo {
            constrained: false,
            r: "Host bench main process runs rdl_loader::write_tpch directly against RustFS + Lakekeeper (unconstrained by query-phase cgroup limits; timed separately as seed_ms).".into(),
            m: "Host bench main process runs rdl_loader::write_tpch directly against MinIO + Lakekeeper after rdl-init (unconstrained by query-phase cgroup limits; timed separately as seed_ms).".into(),
            j: "Temporary Lakekeeper (--profile seed) initialized via rdl-init (MinIO /minio/health/ready), host bench main process runs rdl_loader::write_tpch into MinIO, temporary Lakekeeper stopped and removed, then all 8 tables registered into Hive Metastore 3.1.3 via Spark CALL hms.system.register_table.".into(),
        },
        plan: prepared.plan.clone(),
        machine: machine.clone(),
        locked_images: prepared.locked_images.all_images(),
        inspected_images: inspected_images.clone(),
        diagnostics: diagnostics.to_vec(),
        raw_outputs: raw_outputs.to_vec(),
        workload: prepared.workload,
        bank: (prepared.workload == Workload::Bank).then(|| bank_state.clone()),
    };
    manifest.write_json(&prepared.output_dir.join("manifest.json"))
}

struct SingleRunOutput {
    queries: Vec<QueryRecord>,
    resources: Vec<ResourceSample>,
    summary: SummaryRow,
    diagnostics: Vec<DiagnosticEvent>,
    raw_outputs: Vec<RawOutputRecord>,
    sampler_used: Option<SamplerKind>,
    image_records: Option<Vec<ImageRecord>>,
    datafusion_observation: Option<DataFusionObservation>,
    captured_baseline: BTreeMap<u8, ResultSet>,
    bank: Option<bank_run::BankRunOutput>,
    bank_seed: Vec<crate::bank::SeededTable>,
}

async fn execute_single_run<F>(
    prepared: &PreparedBench,
    run: &PreparedRun,
    expected_answers: Option<&BTreeMap<u8, ResultSet>>,
    bank_baselines: &BTreeMap<(String, u32), BTreeMap<u8, ResultSet>>,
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
    let mut raw_outputs = Vec::new();
    let mut captured_baseline = BTreeMap::new();
    let mut datafusion_observation: Option<DataFusionObservation> = None;

    let mut guard = ComposeGuard {
        repo_root: prepared.repo_root.clone(),
        compose_file: compose_file.to_owned(),
        env_path: run.env_path.clone(),
        limits_path: run.limits_path.clone(),
        project: run.compose_project.clone(),
        include_seed_profile: stack == StackKind::J,
        active: false,
    };

    // Pre-pull `rdl_runtime` image for R/M stacks or pre-build Stack J custom images before cold-start timing.
    match stack {
        StackKind::R | StackKind::M => match prepared.locked_images.rdl_runtime_image() {
            Ok(runtime_img) => {
                on_progress("  Ensuring rdl_runtime container image is present locally...");
                if let Err(err) = ensure_docker_image_pulled(runtime_img) {
                    return failed_startup(
                        stack,
                        config,
                        scale_str,
                        format!("failed pulling rdl_runtime image: {err}"),
                        queries,
                        resources,
                        diagnostics,
                    );
                }
            }
            Err(err) => {
                return failed_startup(
                    stack,
                    config,
                    scale_str,
                    err.to_string(),
                    queries,
                    resources,
                    diagnostics,
                );
            }
        },
        StackKind::J => {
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

    let mut extra_spark_confs = spark_confs_for(&prepared.profile, config);
    if prepared.workload == Workload::Bank && stack == StackKind::J {
        extra_spark_confs.extend(bank_run::spark_event_log_confs());
        if let Err(err) = bank_run::prepare_spark_event_dir(&guard) {
            let _ = guard.down();
            return failed_startup(
                stack,
                config,
                scale_str,
                format!("cannot create Spark event-log directory: {err}"),
                queries,
                resources,
                diagnostics,
            );
        }
    }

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
                let df_limit = prepared.profile.limits.service_limit(stack, "datafusion")?;
                let runtime_image = prepared.locked_images.rdl_runtime_image()?;
                let container_name = worker_container_name(stack);
                let _worker_guard = WorkerContainerGuard::new(&container_name);
                let queries_root = prepared.repo_root.join("bench").join("queries");
                let spec = WorkerContainerSpec {
                    container_name: &container_name,
                    runtime_image,
                    rdl_binary_path: &prepared.rdl_binary_path,
                    queries_root_dir: &queries_root,
                    limit: df_limit,
                    config: &run.config,
                    query_timeout_secs: prepared.profile.query_timeout_secs,
                    queries_subdir: prepared.workload.queries_subdir(),
                };
                let child = spawn_worker_container(&spec, true, None)?;
                let output =
                    tokio::time::timeout(Duration::from_secs(120), child.wait_with_output())
                        .await
                        .map_err(|_| {
                            remove_worker_container(&container_name);
                            BenchError::Command {
                                command: format!("docker run {container_name} --probe"),
                                message: "probe container timed out after 120s".into(),
                            }
                        })?
                        .map_err(|source| BenchError::Command {
                            command: format!("docker run {container_name} --probe"),
                            message: source.to_string(),
                        })?;
                if !output.status.success() {
                    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
                    return Err(BenchError::Command {
                        command: format!("docker run {container_name} --probe"),
                        message: format!("exited with {}: {stderr}", output.status),
                    });
                }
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

    // Step 2.4: Seed TPC-H dataset in the host main process (unconstrained, timed separately).
    on_progress(&format!(
        "  Step 4/8: Seeding {} SF{scale_str}...",
        prepared.workload.title()
    ));
    let seed_t0 = Instant::now();
    let mut bank_seed = Vec::new();
    let seed_res = match (prepared.workload, stack) {
        (Workload::Bank, _) => {
            match bank_run::seed(prepared, run, &guard, &extra_spark_confs).await {
                Ok(tables) => {
                    bank_seed = tables;
                    Ok(())
                }
                Err(err) => Err(err),
            }
        }
        (_, StackKind::R | StackKind::M) => seed_lakekeeper_stack_in_process(run).await,
        (_, StackKind::J) => {
            seed_stack_j(&prepared.repo_root, &guard, run, &extra_spark_confs).await
        }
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

    // Discover active compose runtime containers (after temporary seed Lakekeeper removed for J).
    let (mut sampler_kind, container_targets) = match discover_containers(&run.compose_project) {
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
        "    Resource sampler: {} ({} compose containers)",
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
    let mut idle_sampler = ResourceSampler::new(sampler_kind, container_targets.clone());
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

    // Step 2.6 & 2.7: Run 1 cold round + warm_rounds warm rounds with 1-second container sampling.
    on_progress(&format!(
        "  Step 6-7/8: Executing 1 cold + {} warm rounds ({} queries/round)...",
        prepared.profile.warm_rounds,
        prepared.workload.query_count()
    ));
    let query_timeout = Duration::from_secs(prepared.profile.query_timeout_secs);
    let mut round_samples_list: Vec<Vec<ResourceSample>> = Vec::new();

    let mut bank_output: Option<bank_run::BankRunOutput> = None;
    if prepared.workload == Workload::Bank {
        let mut sinks = bank_run::MainSinks {
            queries: &mut queries,
            resources: &mut resources,
            round_samples: &mut round_samples_list,
            diagnostics: &mut diagnostics,
            raw_outputs: &mut raw_outputs,
        };
        let out = bank_run::run_job_days(
            prepared,
            run,
            &guard,
            &container_targets,
            sampler_kind,
            &extra_spark_confs,
            bank_baselines,
            &mut sinks,
            on_progress,
        )
        .await;
        if let Some(kind) = out.sampler_used {
            sampler_kind = kind;
        }
        datafusion_observation = out.observation.clone();
        bank_output = Some(out);
    } else {
        match stack {
            StackKind::R | StackKind::M => {
                let df_res = run_datafusion_worker_rounds(
                    prepared,
                    run,
                    &container_targets,
                    sample_interval,
                    query_timeout,
                    expected_answers,
                    &mut captured_baseline,
                    &mut queries,
                    &mut resources,
                    &mut round_samples_list,
                    &mut diagnostics,
                    &mut raw_outputs,
                    on_progress,
                )
                .await;

                if let Some(used_kind) = df_res.sampler_used {
                    sampler_kind = used_kind;
                }
                datafusion_observation = df_res.observation;
            }
            StackKind::J => {
                let queries_dir = prepared
                    .repo_root
                    .join("bench")
                    .join("queries")
                    .join("tpch");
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
                        ResourceSampler::new(sampler_kind, container_targets.clone());
                    let handle = PhaseSamplingHandle::start(
                        round_sampler,
                        stack,
                        scale_str.to_owned(),
                        phase_name,
                        sample_interval,
                    );

                    if spark_session.is_none() {
                        match start_j_query_session(
                            prepared,
                            run,
                            &extra_spark_confs,
                            round_u32,
                            &mut queries,
                            &mut diagnostics,
                            &mut raw_outputs,
                        )
                        .await
                        {
                            Some(session) => spark_session = Some(session),
                            None => {
                                let round_samples = handle.stop().await;
                                resources.extend(round_samples.clone());
                                round_samples_list.push(round_samples);
                                for &qid in query_ids {
                                    queries.push(QueryRecord {
                                        stack: stack.as_str().to_owned(),
                                        config: config.as_str().to_owned(),
                                        scale: scale_str.to_owned(),
                                        round: round_u32,
                                        query: format!("q{qid:02}"),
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
                                &mut raw_outputs,
                            )
                            .await;
                        }
                        let Some(session) = spark_session.as_mut() else {
                            queries.push(QueryRecord {
                                stack: stack.as_str().to_owned(),
                                config: config.as_str().to_owned(),
                                scale: scale_str.to_owned(),
                                round: round_u32,
                                query: format!("q{qid:02}"),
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
                            &prepared.output_dir,
                            stack,
                            config,
                            scale_str,
                            round_u32,
                            qid,
                            query_timeout,
                            expected_answers,
                            &mut captured_baseline,
                            &mut diagnostics,
                            &mut raw_outputs,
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
    }

    // Step 2.8: Collect compressed runtime image download sizes (linux/amd64, deduplicated per
    // stack; plus local Docker inspect .Size for diagnostics) + rdl binary size.
    on_progress("  Step 8/8: Inspecting Docker image sizes and tearing down...");
    let (image_records, container_images_bytes) = match prepared
        .locked_images
        .runtime_images_for(stack)
    {
        Ok(refs) => {
            let locked_map = prepared.locked_images.all_images();
            let maven_coords = load_maven_coords_from_project(&prepared.repo_root);
            match inspect_images_compressed(&refs, &locked_map, maven_coords.as_ref(), true).await {
                Ok((recs, total)) => (Some(recs), total),
                Err(err) => {
                    tracing::warn!(error = %err, "failed inspecting compressed image sizes");
                    (None, None)
                }
            }
        }
        Err(_) => (None, None),
    };
    let rdl_binary_bytes = match stack {
        StackKind::R | StackKind::M => prepared.rdl_binary_bytes,
        StackKind::J => None,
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
        container_images_bytes,
        rdl_binary_bytes,
        queries: &queries,
        idle_samples: &idle_samples,
        round_samples: &round_samples_list,
    });

    SingleRunOutput {
        queries,
        resources,
        summary,
        diagnostics,
        raw_outputs,
        sampler_used: Some(sampler_kind),
        image_records,
        datafusion_observation,
        captured_baseline,
        bank: bank_output,
        bank_seed,
    }
}

struct DataFusionRoundsOutcome {
    sampler_used: Option<SamplerKind>,
    observation: Option<DataFusionObservation>,
}

/// Run all scheduled rounds (1 cold + N warm) for Stack R or Stack M inside a single cgroup-limited
/// `rdl-bench-<stack>-datafusion` Docker container, switching sampling phases on `round_start` /
/// `round_end` events and performing result comparison in the parent process.
#[allow(clippy::too_many_arguments)]
async fn run_datafusion_worker_rounds<F>(
    prepared: &PreparedBench,
    run: &PreparedRun,
    compose_targets: &[ContainerTarget],
    sample_interval: Duration,
    query_timeout: Duration,
    expected_answers: Option<&BTreeMap<u8, ResultSet>>,
    captured_baseline: &mut BTreeMap<u8, ResultSet>,
    queries: &mut Vec<QueryRecord>,
    resources: &mut Vec<ResourceSample>,
    round_samples_list: &mut Vec<Vec<ResourceSample>>,
    diagnostics: &mut Vec<DiagnosticEvent>,
    raw_outputs: &mut Vec<RawOutputRecord>,
    on_progress: &mut F,
) -> DataFusionRoundsOutcome
where
    F: FnMut(&str),
{
    let stack = run.scheduled.stack;
    let config = run.scheduled.config;
    let scale_str = run.scheduled.scale.as_str();
    let container_name = worker_container_name(stack);
    let queries_root = prepared.repo_root.join("bench").join("queries");

    let (df_limit, runtime_image) = match (
        prepared.profile.limits.service_limit(stack, "datafusion"),
        prepared.locked_images.rdl_runtime_image(),
    ) {
        (Ok(l), Ok(img)) => (l, img),
        (Err(e), _) | (_, Err(e)) => {
            record_remaining_failures(
                stack,
                config,
                scale_str,
                &build_full_schedule(&run.scheduled.round_queries, config),
                &e.to_string(),
                queries,
                diagnostics,
            );
            return DataFusionRoundsOutcome {
                sampler_used: None,
                observation: None,
            };
        }
    };

    let mut remaining_rounds = build_full_schedule(&run.scheduled.round_queries, config);
    let mut final_sampler_kind: Option<SamplerKind> = None;
    let mut final_observation: Option<DataFusionObservation> = None;

    while !remaining_rounds.is_empty() {
        let schedule = WorkerSchedule {
            rounds: remaining_rounds.clone(),
            bank: None,
        };
        let _worker_guard = WorkerContainerGuard::new(&container_name);
        let spec = WorkerContainerSpec {
            container_name: &container_name,
            runtime_image,
            rdl_binary_path: &prepared.rdl_binary_path,
            queries_root_dir: &queries_root,
            limit: df_limit,
            config: &run.config,
            query_timeout_secs: prepared.profile.query_timeout_secs,
            queries_subdir: prepared.workload.queries_subdir(),
        };

        let mut child = match spawn_worker_container(&spec, false, Some(&schedule)) {
            Ok(c) => c,
            Err(err) => {
                record_remaining_failures(
                    stack,
                    config,
                    scale_str,
                    &remaining_rounds,
                    &err.to_string(),
                    queries,
                    diagnostics,
                );
                break;
            }
        };

        let Some(stdout) = child.stdout.take() else {
            remove_worker_container(&container_name);
            record_remaining_failures(
                stack,
                config,
                scale_str,
                &remaining_rounds,
                "failed capturing worker stdout",
                queries,
                diagnostics,
            );
            break;
        };
        let stderr_task = child.stderr.take().map(|stderr| {
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut buf = String::new();
                let mut lines = Vec::new();
                while let Ok(n) = reader.read_line(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let trimmed = buf.trim().to_owned();
                    if !trimmed.is_empty() {
                        lines.push(trimmed);
                    }
                    buf.clear();
                }
                lines
            })
        });

        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let mut query_targets: Vec<ContainerTarget> = compose_targets.to_vec();
        let mut query_sampler_kind = sampler_kind_for(&query_targets);
        let mut active_sampler_handle: Option<PhaseSamplingHandle> = None;

        // Track exactly how far into `remaining_rounds` we have completed.
        let mut round_pos = 0usize;
        let mut query_pos = 0usize;
        let mut saw_ready = false;
        let mut worker_failure: Option<String> = None;
        let mut failed_event_line: Option<String> = None;

        let read_timeout = query_timeout + Duration::from_secs(30);

        loop {
            line.clear();
            let read_res = tokio::time::timeout(read_timeout, reader.read_line(&mut line)).await;
            match read_res {
                Err(_) => {
                    worker_failure = Some(format!(
                        "worker container timed out after {}s without emitting an event",
                        read_timeout.as_secs()
                    ));
                    break;
                }
                Ok(Err(err)) => {
                    worker_failure = Some(format!("worker stdout read error: {err}"));
                    break;
                }
                Ok(Ok(0)) => {
                    // EOF: check if all scheduled rounds completed.
                    if round_pos < remaining_rounds.len() {
                        worker_failure = Some("worker exited prematurely".into());
                    }
                    break;
                }
                Ok(Ok(_)) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let event: WorkerEvent = match serde_json::from_str(trimmed) {
                        Ok(ev) => ev,
                        Err(err) => {
                            failed_event_line = Some(trimmed.to_owned());
                            worker_failure = Some(format!(
                                "invalid worker JSON event: {err} (line: {})",
                                &trimmed[..trimmed.len().min(200)]
                            ));
                            break;
                        }
                    };

                    match event {
                        WorkerEvent::Ready {
                            target_partitions,
                            available_parallelism,
                            cgroup_cpu_max,
                            cgroup_memory_max,
                        } => {
                            saw_ready = true;
                            let mut observed_cpu_max = cgroup_cpu_max;
                            let mut observed_memory_max = cgroup_memory_max;

                            if let Ok(Some(worker_target)) =
                                discover_container_by_name(&container_name, "rdl-datafusion")
                            {
                                let (host_cpu, host_mem) = read_cgroup_limits(&worker_target);
                                if host_cpu.is_some() {
                                    observed_cpu_max = host_cpu;
                                }
                                if host_mem.is_some() {
                                    observed_memory_max = host_mem;
                                }
                                query_targets.push(worker_target);
                                query_targets.sort_by(|a, b| a.service.cmp(&b.service));
                                query_sampler_kind = sampler_kind_for(&query_targets);
                            }
                            final_sampler_kind = Some(query_sampler_kind);

                            on_progress(&format!(
                                "    Worker container ready ({container_name}): sampler={} target_partitions={target_partitions} available_parallelism={available_parallelism} cpu.max={} memory.max={}",
                                query_sampler_kind.as_str(),
                                observed_cpu_max.as_deref().unwrap_or("<unavailable>"),
                                observed_memory_max.as_deref().unwrap_or("<unavailable>"),
                            ));

                            if final_observation.is_none() {
                                final_observation = Some(DataFusionObservation {
                                    stack: stack.as_str().to_owned(),
                                    scale: scale_str.to_owned(),
                                    container_name: container_name.clone(),
                                    configured_cpus: df_limit.cpus,
                                    configured_memory_mb: df_limit.memory_mb,
                                    observed_cpu_max,
                                    observed_memory_max,
                                    target_partitions: Some(target_partitions),
                                    available_parallelism: Some(available_parallelism),
                                });
                            }
                        }
                        WorkerEvent::RoundStart { round, phase } => {
                            on_progress(&format!(
                                "    Round {round}/{} ({phase})...",
                                prepared.profile.warm_rounds
                            ));
                            if let Some(prev) = active_sampler_handle.take() {
                                let samples = prev.stop().await;
                                resources.extend(samples.clone());
                                round_samples_list.push(samples);
                            }
                            let round_sampler =
                                ResourceSampler::new(query_sampler_kind, query_targets.clone());
                            active_sampler_handle = Some(PhaseSamplingHandle::start(
                                round_sampler,
                                stack,
                                scale_str.to_owned(),
                                phase,
                                sample_interval,
                            ));
                        }
                        WorkerEvent::Query {
                            round,
                            qid,
                            plan_ms,
                            exec_ms,
                            wall_ms,
                            result_set,
                            error,
                        } => {
                            let query_name = format!("q{qid:02}");
                            let status = if let Some(err_msg) = error {
                                QueryStatus::Fail { error: err_msg }
                            } else if let Some(actual) = result_set {
                                match query_by_id(qid) {
                                    Ok(qmeta) => {
                                        let expected = expected_answers
                                            .and_then(|map| map.get(&qid))
                                            .or_else(|| captured_baseline.get(&qid));
                                        if let Some(exp) = expected {
                                            compare_results(exp, &actual, qmeta.order)
                                        } else {
                                            captured_baseline.insert(qid, actual);
                                            QueryStatus::Match
                                        }
                                    }
                                    Err(err) => QueryStatus::Fail {
                                        error: err.to_string(),
                                    },
                                }
                            } else {
                                QueryStatus::Fail {
                                    error: "worker omitted result_set without error".into(),
                                }
                            };

                            if !status.is_match() {
                                save_worker_raw_outputs(
                                    &prepared.output_dir,
                                    stack,
                                    config,
                                    scale_str,
                                    round,
                                    &query_name,
                                    status.label(),
                                    Some(trimmed),
                                    &[],
                                    raw_outputs,
                                );
                                diagnostics.push(DiagnosticEvent {
                                    stack: stack.as_str().to_owned(),
                                    config: config.as_str().to_owned(),
                                    scale: scale_str.to_owned(),
                                    round,
                                    query: query_name.clone(),
                                    status: status.label().to_owned(),
                                    detail: status.to_string(),
                                });
                            }
                            queries.push(QueryRecord {
                                stack: stack.as_str().to_owned(),
                                config: config.as_str().to_owned(),
                                scale: scale_str.to_owned(),
                                round,
                                query: query_name,
                                status: status.label().to_owned(),
                                plan_ms,
                                exec_ms,
                                wall_ms: Some(wall_ms),
                            });

                            query_pos += 1;
                        }
                        // Bank-only events never occur in TPC-H schedules.
                        WorkerEvent::QueryStart { .. }
                        | WorkerEvent::QueryPlan { .. }
                        | WorkerEvent::QueryMetrics { .. } => {}
                        WorkerEvent::RoundEnd { round: _ } => {
                            if let Some(handle) = active_sampler_handle.take() {
                                let samples = handle.stop().await;
                                resources.extend(samples.clone());
                                round_samples_list.push(samples);
                            }
                            round_pos += 1;
                            query_pos = 0;
                        }
                    }
                }
            }
        }

        if let Some(handle) = active_sampler_handle.take() {
            let samples = handle.stop().await;
            resources.extend(samples.clone());
            round_samples_list.push(samples);
        }

        let exit_status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .ok()
            .and_then(|r| r.ok());
        remove_worker_container(&container_name);

        let stderr_lines = if let Some(task) = stderr_task {
            tokio::time::timeout(Duration::from_secs(3), task)
                .await
                .ok()
                .and_then(|r| r.ok())
                .unwrap_or_default()
        } else {
            Vec::new()
        };

        if let Some(base_reason) = worker_failure {
            let exit_note = match exit_status.and_then(|s| s.code()) {
                Some(137) => "exit code 137 (SIGKILL / cgroup OOM killed)".to_owned(),
                Some(code) => format!("exit code {code}"),
                None => "terminated by signal".to_owned(),
            };
            let stderr_tail = if stderr_lines.is_empty() {
                String::new()
            } else {
                let start = stderr_lines.len().saturating_sub(5);
                format!("; stderr: {}", stderr_lines[start..].join(" | "))
            };
            let full_reason = format!("{base_reason} ({exit_note}{stderr_tail})");

            if !saw_ready {
                // Worker could not even start (e.g. dynamic library issue or OOM during connect).
                if let Some(first_round) = remaining_rounds.first()
                    && let Some(&first_qid) = first_round.queries.first()
                {
                    let qname = format!("q{first_qid:02}");
                    save_worker_raw_outputs(
                        &prepared.output_dir,
                        stack,
                        config,
                        scale_str,
                        first_round.round,
                        &qname,
                        "FAIL",
                        failed_event_line.as_deref(),
                        &stderr_lines,
                        raw_outputs,
                    );
                }
                record_remaining_failures(
                    stack,
                    config,
                    scale_str,
                    &remaining_rounds,
                    &full_reason,
                    queries,
                    diagnostics,
                );
                break;
            }

            // Record FAIL for the exact in-flight query (no retry), then advance past it.
            if round_pos < remaining_rounds.len()
                && query_pos < remaining_rounds[round_pos].queries.len()
            {
                let failed_round = remaining_rounds[round_pos].round;
                let failed_qid = remaining_rounds[round_pos].queries[query_pos];
                let qname = format!("q{failed_qid:02}");
                save_worker_raw_outputs(
                    &prepared.output_dir,
                    stack,
                    config,
                    scale_str,
                    failed_round,
                    &qname,
                    "FAIL",
                    failed_event_line.as_deref(),
                    &stderr_lines,
                    raw_outputs,
                );
                diagnostics.push(DiagnosticEvent {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round: failed_round,
                    query: qname.clone(),
                    status: "FAIL".into(),
                    detail: full_reason,
                });
                queries.push(QueryRecord {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round: failed_round,
                    query: qname,
                    status: "FAIL".into(),
                    plan_ms: None,
                    exec_ms: None,
                    wall_ms: None,
                });

                // Build remaining unexecuted rounds/queries strictly after the failed query.
                let mut next_rounds = Vec::new();
                let tail_queries = &remaining_rounds[round_pos].queries[query_pos + 1..];
                if !tail_queries.is_empty() {
                    next_rounds.push(WorkerRoundPlan {
                        round: remaining_rounds[round_pos].round,
                        phase: remaining_rounds[round_pos].phase.clone(),
                        queries: tail_queries.to_vec(),
                    });
                }
                next_rounds.extend_from_slice(&remaining_rounds[round_pos + 1..]);
                remaining_rounds = next_rounds;
            } else {
                break;
            }
        } else {
            break;
        }
    }

    DataFusionRoundsOutcome {
        sampler_used: final_sampler_kind,
        observation: final_observation,
    }
}

fn build_full_schedule(round_queries: &[Vec<u8>], config: StackConfig) -> Vec<WorkerRoundPlan> {
    round_queries
        .iter()
        .enumerate()
        .map(|(idx, qids)| {
            let round = idx as u32;
            let phase = if round == 0 {
                phase_label(config, "cold")
            } else {
                phase_label(config, "warm")
            };
            WorkerRoundPlan {
                round,
                phase,
                queries: qids.clone(),
            }
        })
        .collect()
}

fn record_remaining_failures(
    stack: StackKind,
    config: StackConfig,
    scale_str: &str,
    rounds: &[WorkerRoundPlan],
    reason: &str,
    queries: &mut Vec<QueryRecord>,
    diagnostics: &mut Vec<DiagnosticEvent>,
) {
    let mut logged_diag = false;
    for r in rounds {
        for &qid in &r.queries {
            let qname = format!("q{qid:02}");
            if !logged_diag {
                diagnostics.push(DiagnosticEvent {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round: r.round,
                    query: qname.clone(),
                    status: "FAIL".into(),
                    detail: reason.to_owned(),
                });
                logged_diag = true;
            }
            queries.push(QueryRecord {
                stack: stack.as_str().to_owned(),
                config: config.as_str().to_owned(),
                scale: scale_str.to_owned(),
                round: r.round,
                query: qname,
                status: "FAIL".into(),
                plan_ms: None,
                exec_ms: None,
                wall_ms: None,
            });
        }
    }
}

struct WorkerContainerGuard {
    name: String,
}

impl WorkerContainerGuard {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
        }
    }
}

impl Drop for WorkerContainerGuard {
    fn drop(&mut self) {
        remove_worker_container(&self.name);
    }
}

fn ensure_docker_image_pulled(reference: &str) -> Result<(), BenchError> {
    let inspect = Command::new("docker")
        .args(["image", "inspect", reference])
        .output()
        .map_err(|source| BenchError::Command {
            command: format!("docker image inspect {reference}"),
            message: source.to_string(),
        })?;
    if inspect.status.success() {
        return Ok(());
    }
    let pull = Command::new("docker")
        .args(["pull", reference])
        .output()
        .map_err(|source| BenchError::Command {
            command: format!("docker pull {reference}"),
            message: source.to_string(),
        })?;
    if !pull.status.success() {
        return Err(BenchError::Command {
            command: format!("docker pull {reference}"),
            message: String::from_utf8_lossy(&pull.stderr).trim().to_owned(),
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn start_j_query_session(
    prepared: &PreparedBench,
    run: &PreparedRun,
    extra_spark_confs: &[String],
    round: u32,
    queries: &mut Vec<QueryRecord>,
    diagnostics: &mut Vec<DiagnosticEvent>,
    raw_outputs: &mut Vec<RawOutputRecord>,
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
                save_spark_raw_outputs(
                    &prepared.output_dir,
                    stack,
                    config,
                    scale,
                    round,
                    "session_start",
                    "FAIL",
                    session.last_raw_stdout(),
                    session.last_raw_stderr(),
                    raw_outputs,
                );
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
async fn run_spark_query(
    session: &mut SparkSession,
    queries_dir: &Path,
    output_dir: &Path,
    stack: StackKind,
    config: StackConfig,
    scale_str: &str,
    round: u32,
    qid: u8,
    timeout: Duration,
    expected_answers: Option<&BTreeMap<u8, ResultSet>>,
    captured_baseline: &mut BTreeMap<u8, ResultSet>,
    diagnostics: &mut Vec<DiagnosticEvent>,
    raw_outputs: &mut Vec<RawOutputRecord>,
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
                || detail.contains("missing BEGIN")
                || detail.contains("missing END")
                || detail.contains("OutOfMemoryError");
            save_spark_raw_outputs(
                output_dir,
                stack,
                config,
                scale_str,
                round,
                query.name,
                "FAIL",
                session.last_raw_stdout(),
                session.last_raw_stderr(),
                raw_outputs,
            );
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
            if !out.filtered_non_data.is_empty() {
                diagnostics.push(DiagnosticEvent {
                    stack: stack.as_str().to_owned(),
                    config: config.as_str().to_owned(),
                    scale: scale_str.to_owned(),
                    round,
                    query: query.name.to_owned(),
                    status: "NOTE".into(),
                    detail: format_filtered_non_data_detail(&out.filtered_non_data),
                });
            }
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
                save_spark_raw_outputs(
                    output_dir,
                    stack,
                    config,
                    scale_str,
                    round,
                    query.name,
                    status.label(),
                    &out.raw_stdout,
                    &out.raw_stderr,
                    raw_outputs,
                );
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

fn format_filtered_non_data_detail(lines: &[FilteredSparkLine]) -> String {
    let preview: Vec<String> = lines
        .iter()
        .take(5)
        .map(|entry| format!("[{}] {}", entry.kind.as_str(), entry.line))
        .collect();
    let suffix = if lines.len() > 5 {
        format!(" (+{} more)", lines.len() - 5)
    } else {
        String::new()
    };
    format!(
        "filtered {} recognized non-data line(s) inside BEGIN/END frame: {}{suffix}",
        lines.len(),
        preview.join(" | ")
    )
}

fn raw_output_prefix(
    stack: StackKind,
    config: StackConfig,
    scale_str: &str,
    round: u32,
    query: &str,
) -> String {
    let scale_safe = scale_str.replace('.', "_");
    format!(
        "{}-{}-sf{}-r{}-{}",
        stack.as_str(),
        config.as_str(),
        scale_safe,
        round,
        query
    )
}

fn unique_raw_filename(raw_dir: &Path, base: &str, ext: &str) -> String {
    let first = format!("{base}.{ext}");
    if !raw_dir.join(&first).exists() {
        return first;
    }
    for n in 2..=10_000u32 {
        let candidate = format!("{base}-{n}.{ext}");
        if !raw_dir.join(&candidate).exists() {
            return candidate;
        }
    }
    format!("{base}-overflow.{ext}")
}

fn format_lines_for_archive(lines: &[String]) -> String {
    let mut out = String::new();
    for line in lines {
        out.push_str(line.trim_end_matches(['\r', '\n']));
        out.push('\n');
    }
    out
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn save_spark_raw_outputs(
    output_dir: &Path,
    stack: StackKind,
    config: StackConfig,
    scale_str: &str,
    round: u32,
    query: &str,
    status: &str,
    raw_stdout: &[String],
    raw_stderr: &[String],
    raw_outputs: &mut Vec<RawOutputRecord>,
) {
    let raw_dir = output_dir.join("raw");
    if let Err(err) = fs::create_dir_all(&raw_dir) {
        tracing::warn!(
            path = %raw_dir.display(),
            error = %err,
            "failed creating raw output directory"
        );
        return;
    }

    let prefix = raw_output_prefix(stack, config, scale_str, round, query);
    let stdout_name = unique_raw_filename(&raw_dir, &prefix, "stdout.txt");
    let stderr_name = unique_raw_filename(&raw_dir, &prefix, "stderr.txt");
    let mut saved_files = Vec::new();

    let stdout_path = raw_dir.join(&stdout_name);
    if let Err(err) = fs::write(&stdout_path, format_lines_for_archive(raw_stdout)) {
        tracing::warn!(
            path = %stdout_path.display(),
            error = %err,
            "failed writing Spark raw stdout archive"
        );
    } else {
        saved_files.push(format!("raw/{stdout_name}"));
    }

    let stderr_path = raw_dir.join(&stderr_name);
    if let Err(err) = fs::write(&stderr_path, format_lines_for_archive(raw_stderr)) {
        tracing::warn!(
            path = %stderr_path.display(),
            error = %err,
            "failed writing Spark raw stderr archive"
        );
    } else {
        saved_files.push(format!("raw/{stderr_name}"));
    }

    if !saved_files.is_empty() {
        raw_outputs.push(RawOutputRecord {
            stack: stack.as_str().to_owned(),
            config: config.as_str().to_owned(),
            scale: scale_str.to_owned(),
            round,
            query: query.to_owned(),
            status: status.to_owned(),
            files: saved_files,
        });
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn save_worker_raw_outputs(
    output_dir: &Path,
    stack: StackKind,
    config: StackConfig,
    scale_str: &str,
    round: u32,
    query: &str,
    status: &str,
    raw_event_line: Option<&str>,
    raw_stderr: &[String],
    raw_outputs: &mut Vec<RawOutputRecord>,
) {
    let raw_dir = output_dir.join("raw");
    if let Err(err) = fs::create_dir_all(&raw_dir) {
        tracing::warn!(
            path = %raw_dir.display(),
            error = %err,
            "failed creating raw output directory"
        );
        return;
    }

    let prefix = raw_output_prefix(stack, config, scale_str, round, query);
    let mut saved_files = Vec::new();

    if let Some(event_line) = raw_event_line {
        let event_name = unique_raw_filename(&raw_dir, &prefix, "event.jsonl");
        let event_path = raw_dir.join(&event_name);
        let content = format!("{}\n", event_line.trim_end_matches(['\r', '\n']));
        if let Err(err) = fs::write(&event_path, content) {
            tracing::warn!(
                path = %event_path.display(),
                error = %err,
                "failed writing worker raw event archive"
            );
        } else {
            saved_files.push(format!("raw/{event_name}"));
        }
    }

    if !raw_stderr.is_empty() {
        let stderr_name = unique_raw_filename(&raw_dir, &prefix, "stderr.txt");
        let stderr_path = raw_dir.join(&stderr_name);
        if let Err(err) = fs::write(&stderr_path, format_lines_for_archive(raw_stderr)) {
            tracing::warn!(
                path = %stderr_path.display(),
                error = %err,
                "failed writing worker raw stderr archive"
            );
        } else {
            saved_files.push(format!("raw/{stderr_name}"));
        }
    }

    // If a worker exited or timed out without emitting either an event line or stderr,
    // still write an empty `.event.jsonl` marker file so the FAIL is explicitly accounted for.
    if saved_files.is_empty() {
        let event_name = unique_raw_filename(&raw_dir, &prefix, "event.jsonl");
        let event_path = raw_dir.join(&event_name);
        if let Err(err) = fs::write(&event_path, "") {
            tracing::warn!(
                path = %event_path.display(),
                error = %err,
                "failed writing empty worker raw event archive"
            );
        } else {
            saved_files.push(format!("raw/{event_name}"));
        }
    }

    if !saved_files.is_empty() {
        raw_outputs.push(RawOutputRecord {
            stack: stack.as_str().to_owned(),
            config: config.as_str().to_owned(),
            scale: scale_str.to_owned(),
            round,
            query: query.to_owned(),
            status: status.to_owned(),
            files: saved_files,
        });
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
        container_images_bytes: None,
        rdl_binary_bytes: None,
        queries: &queries,
        idle_samples: &[],
        round_samples: &[],
    });
    SingleRunOutput {
        queries,
        resources,
        summary,
        diagnostics,
        raw_outputs: Vec::new(),
        sampler_used: None,
        image_records: None,
        datafusion_observation: None,
        captured_baseline: BTreeMap::new(),
        bank: None,
        bank_seed: Vec::new(),
    }
}

async fn run_rdl_init_steps(config: &Config, health: &S3HealthPath) -> Result<(), BenchError> {
    rdl_init::step_buckets_with_health(config, health).await?;
    rdl_init::step_bootstrap(config).await?;
    rdl_init::step_warehouse(config).await?;
    rdl_init::step_namespace(config).await?;
    Ok(())
}

/// Seed TPC-H tables directly in the host bench main process (unconstrained by query-phase cgroup limits).
async fn seed_lakekeeper_stack_in_process(run: &PreparedRun) -> Result<(), BenchError> {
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
/// temporary Lakekeeper (`--profile seed`) -> `rdl init` -> host `rdl_loader::write_tpch` ->
/// extract 8 metadata locations -> stop & remove temporary Lakekeeper -> Spark `CALL hms.system.register_table`.
async fn seed_stack_j(
    repo_root: &Path,
    guard: &ComposeGuard,
    run: &PreparedRun,
    extra_spark_confs: &[String],
) -> Result<(), BenchError> {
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

    let metadata_locations: Result<Vec<(&'static str, String)>, BenchError> = async {
        run_rdl_init_steps(&run.config, &S3HealthPath::Minio).await?;
        seed_lakekeeper_stack_in_process(run).await?;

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
                url: warehouses_url.clone(),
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
                    url: table_url.clone(),
                    source,
                })?;
            locs.push((tbl, meta.metadata_location));
        }
        Ok(locs)
    }
    .await;

    let _ = guard.compose_with_profiles(&["seed"], &["stop", "lakekeeper"]);
    let _ =
        guard.compose_with_profiles(&["seed"], &["rm", "-f", "lakekeeper", "lakekeeper-migrate"]);

    let locations = metadata_locations?;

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
        StackConfig::Spill => format!("spill:{phase}"),
        StackConfig::Joins => format!("joins:{phase}"),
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
        StackConfig::Default | StackConfig::Spill | StackConfig::Joins => Vec::new(),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saves_raw_outputs_for_spark_and_worker_and_lists_relative_paths() -> Result<(), BenchError> {
        let nonce = random_hex(6)?;
        let out_dir = env::temp_dir().join(format!("rdl-bench-raw-test-{nonce}"));
        fs::create_dir_all(&out_dir).map_err(|source| BenchError::Io {
            path: out_dir.clone(),
            source,
        })?;

        let mut records = Vec::new();

        // Stack J FAIL saves both stdout and stderr.
        save_spark_raw_outputs(
            &out_dir,
            StackKind::J,
            StackConfig::Default,
            "1",
            4,
            "q21",
            "FAIL",
            &[
                "__RDL_BEGIN_4__".to_owned(),
                "BAD_ROW".to_owned(),
                "__RDL_QUERY_DONE_4__".to_owned(),
            ],
            &["Time taken: 11.202 seconds, Fetched 100 row(s)\n".to_owned()],
            &mut records,
        );

        // Stack R MISMATCH saves the raw worker NDJSON event line.
        let r_event = r#"{"event":"query","round":1,"qid":6,"wall_ms":120.5,"error":null}"#;
        save_worker_raw_outputs(
            &out_dir,
            StackKind::R,
            StackConfig::Default,
            "1",
            1,
            "q06",
            "MISMATCH",
            Some(r_event),
            &[],
            &mut records,
        );

        // Stack M FAIL without an event line saves stderr.
        save_worker_raw_outputs(
            &out_dir,
            StackKind::M,
            StackConfig::Default,
            "1",
            2,
            "q09",
            "FAIL",
            None,
            &["fatal: OOM killed".to_owned()],
            &mut records,
        );

        assert_eq!(records.len(), 3);
        assert_eq!(
            records[0].files,
            vec![
                "raw/j-default-sf1-r4-q21.stdout.txt",
                "raw/j-default-sf1-r4-q21.stderr.txt"
            ]
        );
        assert_eq!(
            records[1].files,
            vec!["raw/r-default-sf1-r1-q06.event.jsonl"]
        );
        assert_eq!(
            records[2].files,
            vec!["raw/m-default-sf1-r2-q09.stderr.txt"]
        );

        let j_stdout = fs::read_to_string(out_dir.join("raw/j-default-sf1-r4-q21.stdout.txt"))
            .map_err(|source| BenchError::Io {
                path: out_dir.join("raw/j-default-sf1-r4-q21.stdout.txt"),
                source,
            })?;
        assert_eq!(j_stdout, "__RDL_BEGIN_4__\nBAD_ROW\n__RDL_QUERY_DONE_4__\n");

        let r_saved = fs::read_to_string(out_dir.join("raw/r-default-sf1-r1-q06.event.jsonl"))
            .map_err(|source| BenchError::Io {
                path: out_dir.join("raw/r-default-sf1-r1-q06.event.jsonl"),
                source,
            })?;
        assert_eq!(r_saved, format!("{r_event}\n"));

        // Verify JSON representation matches what `manifest.json` writes.
        let json = serde_json::to_string(&records).map_err(|e| BenchError::Json(e.to_string()))?;
        assert!(json.contains("raw/j-default-sf1-r4-q21.stdout.txt"));
        assert!(json.contains("raw/r-default-sf1-r1-q06.event.jsonl"));
        assert!(json.contains("raw/m-default-sf1-r2-q09.stderr.txt"));

        let _ = fs::remove_dir_all(&out_dir);
        Ok(())
    }
}
