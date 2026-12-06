use std::{collections::BTreeMap, fs, path::Path, process::Command};

use serde::Serialize;

use crate::{
    BenchError,
    plan::BenchPlan,
    profile::{BenchProfile, ServiceLimit},
    sampler::SamplerKind,
};

/// Sanitized host machine specification (deliberately excludes hostname, IP, username, credentials).
#[derive(Clone, Debug, Serialize)]
pub struct MachineInfo {
    pub cpu_model: String,
    pub cpu_cores: usize,
    pub memory_bytes: Option<u64>,
    pub os: String,
    pub kernel: String,
    pub arch: String,
    pub docker_version: String,
    pub compose_version: String,
}

/// Inspected runtime Docker image metadata.
#[derive(Clone, Debug, Serialize)]
pub struct ImageRecord {
    pub reference: String,
    pub id: Option<String>,
    pub size_bytes: Option<u64>,
}

/// Observed execution metadata for one cgroup-constrained R/M DataFusion worker container.
#[derive(Clone, Debug, Serialize)]
pub struct DataFusionObservation {
    pub stack: String,
    pub scale: String,
    pub container_name: String,
    pub configured_cpus: f64,
    pub configured_memory_mb: u64,
    pub observed_cpu_max: Option<String>,
    pub observed_memory_max: Option<String>,
    pub target_partitions: Option<usize>,
    pub available_parallelism: Option<usize>,
}

/// Documentation of R/M DataFusion containerized execution, network mode, and binary accounting.
#[derive(Clone, Debug, Serialize)]
pub struct DataFusionRuntimeInfo {
    pub enforcement: String,
    pub network_mode: String,
    pub runtime_image: String,
    pub rdl_binary_bytes: Option<u64>,
    pub rdl_binary_build_profile: String,
    pub included_in_rm_image_total: bool,
    pub observations: Vec<DataFusionObservation>,
}

/// Documentation of Stack J's persistent Spark session timing, network mode, and core config.
#[derive(Clone, Debug, Serialize)]
pub struct StackJTimingInfo {
    pub mode: String,
    pub network_mode: String,
    pub driver_and_executor_cores: String,
    pub description: String,
    pub default_conf: String,
    pub tuned_conf: String,
    pub cloud_tuned_overrides: Vec<String>,
}

/// Documentation of how each stack executes seeding (unconstrained by query-phase cgroup limits).
#[derive(Clone, Debug, Serialize)]
pub struct SeedingExecutionInfo {
    pub constrained: bool,
    pub r: String,
    pub m: String,
    pub j: String,
}

/// Diagnostic note recorded for any FAIL, MISMATCH, or filtered non-data stdout event.
#[derive(Clone, Debug, Serialize)]
pub struct DiagnosticEvent {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub round: u32,
    pub query: String,
    pub status: String,
    pub detail: String,
}

/// Raw output files saved under `results/<profile>/<timestamp>/raw/` for a `FAIL` or `MISMATCH` query.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RawOutputRecord {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub round: u32,
    pub query: String,
    pub status: String,
    /// Relative paths (forward-slash normalized) from the run output directory, e.g. `raw/...`.
    pub files: Vec<String>,
}

/// Full benchmark run manifest written to `results/<profile>/<timestamp>/manifest.json`.
#[derive(Clone, Debug, Serialize)]
pub struct Manifest {
    pub timestamp_utc: String,
    pub git_commit: String,
    pub git_dirty: Option<bool>,
    pub seed: u64,
    pub sampler: SamplerKind,
    pub network_comparison: String,
    pub answer_verification: BTreeMap<String, String>,
    pub profile: BenchProfile,
    pub service_limits: BTreeMap<String, BTreeMap<String, ServiceLimit>>,
    pub datafusion_runtime: DataFusionRuntimeInfo,
    pub stack_j_timing: StackJTimingInfo,
    pub seeding_execution: SeedingExecutionInfo,
    pub plan: BenchPlan,
    pub machine: MachineInfo,
    pub locked_images: BTreeMap<String, String>,
    pub inspected_images: BTreeMap<String, Vec<ImageRecord>>,
    pub diagnostics: Vec<DiagnosticEvent>,
    pub raw_outputs: Vec<RawOutputRecord>,
}

impl Manifest {
    pub fn write_json(&self, path: &Path) -> Result<(), BenchError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|source| BenchError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        let json =
            serde_json::to_string_pretty(self).map_err(|e| BenchError::Json(e.to_string()))?;
        fs::write(path, format!("{json}\n")).map_err(|source| BenchError::Io {
            path: path.to_path_buf(),
            source,
        })
    }
}

/// Collect sanitized machine and Docker version metadata.
pub fn collect_machine_info() -> MachineInfo {
    MachineInfo {
        cpu_model: detect_cpu_model(),
        cpu_cores: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1),
        memory_bytes: detect_total_memory_bytes(),
        os: detect_os_name(),
        kernel: detect_kernel_version(),
        arch: std::env::consts::ARCH.to_owned(),
        docker_version: run_stdout("docker", &["version", "--format", "{{.Server.Version}}"])
            .or_else(|| run_stdout("docker", &["--version"]))
            .unwrap_or_else(|| "unknown".into()),
        compose_version: run_stdout("docker", &["compose", "version", "--short"])
            .unwrap_or_else(|| "unknown".into()),
    }
}

/// Inspect current repository `git rev-parse HEAD` and dirty state.
pub fn collect_git_info(repo_root: &Path) -> (String, Option<bool>) {
    let commit = Command::new("git")
        .current_dir(repo_root)
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into());

    let dirty = Command::new("git")
        .current_dir(repo_root)
        .args(["status", "--porcelain"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| !String::from_utf8_lossy(&o.stdout).trim().is_empty());

    (commit, dirty)
}

/// Inspect Docker image IDs and sizes for a stack's runtime images.
pub fn inspect_images(references: &[String]) -> (Vec<ImageRecord>, Option<u64>) {
    let mut records = Vec::with_capacity(references.len());
    let mut seen_ids = BTreeMap::new();
    let mut all_known = !references.is_empty();

    for reference in references {
        let out = run_stdout(
            "docker",
            &[
                "image",
                "inspect",
                "--format",
                "{{.Id}}\t{{.Size}}",
                reference,
            ],
        );
        if let Some(line) = out
            && let Some((id, size_raw)) = line.split_once('\t')
            && let Ok(size) = size_raw.trim().parse::<u64>()
        {
            let id_owned = id.trim().to_owned();
            seen_ids.entry(id_owned.clone()).or_insert(size);
            records.push(ImageRecord {
                reference: reference.clone(),
                id: Some(id_owned),
                size_bytes: Some(size),
            });
        } else {
            all_known = false;
            records.push(ImageRecord {
                reference: reference.clone(),
                id: None,
                size_bytes: None,
            });
        }
    }

    let total = if all_known {
        Some(seen_ids.values().sum())
    } else {
        None
    };
    (records, total)
}

fn run_stdout(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    (!text.is_empty()).then_some(text)
}

fn detect_cpu_model() -> String {
    #[cfg(target_os = "linux")]
    {
        if let Ok(cpuinfo) = fs::read_to_string("/proc/cpuinfo") {
            for line in cpuinfo.lines() {
                if let Some((key, val)) = line.split_once(':')
                    && key.trim() == "model name"
                {
                    let model = val.trim();
                    if !model.is_empty() {
                        return model.to_owned();
                    }
                }
            }
        }
    }
    #[cfg(target_os = "windows")]
    {
        if let Some(model) = run_stdout(
            "powershell",
            &[
                "-NoProfile",
                "-Command",
                "(Get-CimInstance Win32_Processor | Select-Object -First 1 -ExpandProperty Name)",
            ],
        ) {
            return model;
        }
    }
    "unknown".into()
}

fn detect_total_memory_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let meminfo = fs::read_to_string("/proc/meminfo").ok()?;
        for line in meminfo.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
                return Some(kb.saturating_mul(1024));
            }
        }
        None
    }
    #[cfg(target_os = "windows")]
    {
        let raw = run_stdout(
            "powershell",
            &[
                "-NoProfile",
                "-Command",
                "(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory",
            ],
        )?;
        raw.parse::<u64>().ok()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        None
    }
}

fn detect_os_name() -> String {
    #[cfg(target_os = "linux")]
    {
        if let Ok(os_release) = fs::read_to_string("/etc/os-release") {
            for line in os_release.lines() {
                if let Some(rest) = line.strip_prefix("PRETTY_NAME=") {
                    return rest.trim().trim_matches('"').to_owned();
                }
            }
        }
    }
    std::env::consts::OS.to_owned()
}

fn detect_kernel_version() -> String {
    #[cfg(target_os = "linux")]
    {
        if let Ok(release) = fs::read_to_string("/proc/sys/kernel/osrelease") {
            let trimmed = release.trim();
            if !trimmed.is_empty() {
                return trimmed.to_owned();
            }
        }
    }
    run_stdout("uname", &["-r"]).unwrap_or_else(|| "unknown".into())
}
