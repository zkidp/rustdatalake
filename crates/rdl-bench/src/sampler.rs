use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

use chrono::Utc;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::{BenchError, plan::StackKind};

/// Active container resource sampling backend.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum SamplerKind {
    #[serde(rename = "cgroup-v2")]
    CgroupV2,
    #[serde(rename = "docker-stats")]
    DockerStats,
}

impl SamplerKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CgroupV2 => "cgroup-v2",
            Self::DockerStats => "docker-stats",
        }
    }
}

/// One row of `resources.csv`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ResourceSample {
    pub stack: String,
    pub scale: String,
    pub phase: String,
    pub ts: String,
    pub container: String,
    pub mem_bytes: u64,
    pub cpu_usec: u64,
}

/// Discovered running Docker container within a Compose project.
#[derive(Clone, Debug)]
pub struct ContainerTarget {
    pub service: String,
    pub container_id: String,
    pub container_name: String,
    pub cgroup_dir: Option<PathBuf>,
}

/// Parsed single-line JSON entry from `docker stats --no-stream --format json`.
#[derive(Clone, Debug, PartialEq)]
pub struct DockerStatsSample {
    pub id: String,
    pub name: String,
    pub mem_bytes: u64,
    pub cpu_percent: f64,
}

#[derive(Deserialize)]
struct RawDockerStatsLine {
    #[serde(rename = "ID", default)]
    id: String,
    #[serde(rename = "Name", default)]
    name: String,
    #[serde(rename = "MemUsage", default)]
    mem_usage: String,
    #[serde(rename = "CPUPerc", default)]
    cpu_perc: String,
}

/// Parse cgroup v2 `memory.current` content (bytes).
pub fn parse_cgroup_memory_current(content: &str) -> Result<u64, BenchError> {
    let trimmed = content.trim();
    trimmed
        .parse::<u64>()
        .map_err(|_| BenchError::ParseSample(format!("invalid cgroup memory.current: {trimmed:?}")))
}

/// Parse cgroup v2 `cpu.stat` content and return `usage_usec`.
pub fn parse_cgroup_cpu_stat(content: &str) -> Result<u64, BenchError> {
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        if let (Some("usage_usec"), Some(val)) = (parts.next(), parts.next()) {
            return val.parse::<u64>().map_err(|_| {
                BenchError::ParseSample(format!("invalid cgroup cpu.stat usage_usec: {val:?}"))
            });
        }
    }
    Err(BenchError::ParseSample(
        "cgroup cpu.stat missing `usage_usec` field".into(),
    ))
}

/// Extract the unified cgroup v2 relative path from `/proc/<pid>/cgroup` (`0::<path>`).
pub fn parse_proc_cgroup_v2_path(content: &str) -> Option<String> {
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("0::") {
            let trimmed = rest.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

/// Parse a single NDJSON line emitted by `docker stats --no-stream --format json`.
pub fn parse_docker_stats_line(line: &str) -> Result<DockerStatsSample, BenchError> {
    let raw: RawDockerStatsLine = serde_json::from_str(line.trim())
        .map_err(|e| BenchError::ParseSample(format!("invalid docker stats JSON: {e}")))?;
    let mem_part = raw
        .mem_usage
        .split('/')
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            BenchError::ParseSample(format!(
                "missing MemUsage in docker stats: {:?}",
                raw.mem_usage
            ))
        })?;
    let mem_bytes = parse_human_bytes(mem_part)?;
    let cpu_str = raw.cpu_perc.trim().trim_end_matches('%');
    let cpu_percent = cpu_str.parse::<f64>().map_err(|_| {
        BenchError::ParseSample(format!(
            "invalid CPUPerc in docker stats: {:?}",
            raw.cpu_perc
        ))
    })?;
    if !cpu_percent.is_finite() || cpu_percent < 0.0 {
        return Err(BenchError::ParseSample(format!(
            "non-finite/negative CPUPerc in docker stats: {cpu_percent}"
        )));
    }
    Ok(DockerStatsSample {
        id: raw.id,
        name: raw.name,
        mem_bytes,
        cpu_percent,
    })
}

/// Parse Docker human-readable byte strings such as `82.31MiB`, `1.5GiB`, `512kB`, `0B`.
pub fn parse_human_bytes(raw: &str) -> Result<u64, BenchError> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(BenchError::ParseSample("empty byte size string".into()));
    }
    let split_idx = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(s.len());
    let (num_str, unit_raw) = s.split_at(split_idx);
    let value: f64 = num_str
        .parse()
        .map_err(|_| BenchError::ParseSample(format!("invalid numeric size: {s:?}")))?;
    if !value.is_finite() || value < 0.0 {
        return Err(BenchError::ParseSample(format!(
            "non-finite/negative byte size: {s:?}"
        )));
    }
    let unit = unit_raw.trim();
    let multiplier: f64 = match unit {
        "" | "B" | "b" => 1.0,
        "kB" | "KB" | "K" => 1_000.0,
        "KiB" => 1_024.0,
        "MB" | "M" => 1_000_000.0,
        "MiB" => 1_048_576.0,
        "GB" | "G" => 1_000_000_000.0,
        "GiB" => 1_073_741_824.0,
        "TB" | "T" => 1_000_000_000_000.0,
        "TiB" => 1_099_511_627_776.0,
        _ => {
            return Err(BenchError::ParseSample(format!(
                "unsupported byte unit {unit:?} in {s:?}"
            )));
        }
    };
    Ok((value * multiplier).round() as u64)
}

/// Parse `VmRSS:` (bytes) from Linux `/proc/self/status`.
pub fn parse_proc_status_rss_bytes(status: &str) -> Option<u64> {
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
            return Some(kb.saturating_mul(1024));
        }
    }
    None
}

/// Parse `utime + stime` ticks from Linux `/proc/self/stat`.
pub fn parse_proc_stat_cpu_ticks(stat: &str) -> Option<u64> {
    // Field 2 is `(comm)` which may contain spaces or parentheses; locate the final `)`.
    let after_comm = stat.rsplit_once(')')?.1;
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    // After `)`, index 0 is field 3 (`state`), so field 14 (`utime`) is index 11 and field 15 (`stime`) is index 12.
    let utime = fields.get(11)?.parse::<u64>().ok()?;
    let stime = fields.get(12)?.parse::<u64>().ok()?;
    Some(utime.saturating_add(stime))
}

/// Detect whether Linux cgroup v2 unified hierarchy is mounted on this host.
pub fn is_cgroup_v2_available() -> bool {
    Path::new("/sys/fs/cgroup/cgroup.controllers").is_file()
}

/// Discover running containers for a Compose project and resolve their cgroup v2 directories when available.
pub fn discover_containers(
    compose_project: &str,
) -> Result<(SamplerKind, Vec<ContainerTarget>), BenchError> {
    let output = Command::new("docker")
        .args([
            "ps",
            "--no-trunc",
            "--filter",
            &format!("label=com.docker.compose.project={compose_project}"),
            "--format",
            "{{.ID}}\t{{.Label \"com.docker.compose.service\"}}\t{{.Names}}",
        ])
        .output()
        .map_err(|source| BenchError::Command {
            command: "docker ps".into(),
            message: source.to_string(),
        })?;
    if !output.status.success() {
        return Err(BenchError::Command {
            command: "docker ps".into(),
            message: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        });
    }

    let cgroup_v2 = is_cgroup_v2_available();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut targets = Vec::new();
    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split('\t');
        let id = parts.next().unwrap_or("").trim().to_owned();
        let service = parts.next().unwrap_or("").trim().to_owned();
        let name = parts.next().unwrap_or("").trim().to_owned();
        if id.is_empty() || service.is_empty() {
            continue;
        }
        let cgroup_dir = if cgroup_v2 {
            resolve_container_cgroup_v2_dir(&id)
        } else {
            None
        };
        targets.push(ContainerTarget {
            service,
            container_id: id,
            container_name: name,
            cgroup_dir,
        });
    }
    targets.sort_by(|a, b| a.service.cmp(&b.service));

    let kind = if cgroup_v2 && !targets.is_empty() && targets.iter().all(|t| t.cgroup_dir.is_some())
    {
        SamplerKind::CgroupV2
    } else {
        SamplerKind::DockerStats
    };
    Ok((kind, targets))
}

fn resolve_container_cgroup_v2_dir(full_container_id: &str) -> Option<PathBuf> {
    let root = Path::new("/sys/fs/cgroup");

    // 1. Inspect container host PID and read `/proc/<pid>/cgroup` (works for systemd, cgroupfs, nested slices).
    if let Ok(output) = Command::new("docker")
        .args(["inspect", "--format", "{{.State.Pid}}", full_container_id])
        .output()
        && output.status.success()
        && let Ok(pid) = String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse::<u32>()
        && pid > 0
        && let Ok(proc_cgroup) = fs::read_to_string(format!("/proc/{pid}/cgroup"))
        && let Some(rel) = parse_proc_cgroup_v2_path(&proc_cgroup)
    {
        let candidate = root.join(rel.trim_start_matches('/'));
        if has_cgroup_v2_files(&candidate) {
            return Some(candidate);
        }
    }

    // 2. Direct systemd slice & cgroupfs paths.
    [
        root.join(format!("system.slice/docker-{full_container_id}.scope")),
        root.join(format!("docker/{full_container_id}")),
    ]
    .into_iter()
    .find(|candidate| has_cgroup_v2_files(candidate))
}

fn has_cgroup_v2_files(dir: &Path) -> bool {
    dir.join("memory.current").is_file() && dir.join("cpu.stat").is_file()
}

/// Stateful resource sampler supporting cgroup v2 (Linux) and `docker stats` fallback.
pub struct ResourceSampler {
    kind: SamplerKind,
    targets: Vec<ContainerTarget>,
    include_host_process: bool,
    clk_tck: u64,
    last_docker_sample: Option<Instant>,
    docker_cpu_accum_usec: HashMap<String, u64>,
}

impl ResourceSampler {
    pub fn new(
        kind: SamplerKind,
        targets: Vec<ContainerTarget>,
        include_host_process: bool,
    ) -> Self {
        Self {
            kind,
            targets,
            include_host_process,
            clk_tck: detect_clk_tck(),
            last_docker_sample: None,
            docker_cpu_accum_usec: HashMap::new(),
        }
    }

    pub fn kind(&self) -> SamplerKind {
        self.kind
    }

    /// Capture one timestamped snapshot across all tracked containers (and optionally host DataFusion process).
    pub fn sample_once(
        &mut self,
        stack: StackKind,
        scale: &str,
        phase: &str,
    ) -> Result<Vec<ResourceSample>, BenchError> {
        let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
        let mut samples = match self.kind {
            SamplerKind::CgroupV2 => self.sample_cgroup_v2(stack, scale, phase, &ts)?,
            SamplerKind::DockerStats => self.sample_docker_stats(stack, scale, phase, &ts)?,
        };

        if self.include_host_process
            && let Some((mem_bytes, cpu_usec)) = sample_self_process_linux(self.clk_tck)
        {
            samples.push(ResourceSample {
                stack: stack.as_str().to_owned(),
                scale: scale.to_owned(),
                phase: phase.to_owned(),
                ts,
                container: "rdl-datafusion".to_owned(),
                mem_bytes,
                cpu_usec,
            });
        }

        Ok(samples)
    }

    fn sample_cgroup_v2(
        &self,
        stack: StackKind,
        scale: &str,
        phase: &str,
        ts: &str,
    ) -> Result<Vec<ResourceSample>, BenchError> {
        let mut out = Vec::with_capacity(self.targets.len());
        for target in &self.targets {
            let Some(dir) = &target.cgroup_dir else {
                continue;
            };
            let mem_raw = match fs::read_to_string(dir.join("memory.current")) {
                Ok(text) => text,
                Err(_) => continue,
            };
            let cpu_raw = match fs::read_to_string(dir.join("cpu.stat")) {
                Ok(text) => text,
                Err(_) => continue,
            };
            let mem_bytes = parse_cgroup_memory_current(&mem_raw)?;
            let cpu_usec = parse_cgroup_cpu_stat(&cpu_raw)?;
            out.push(ResourceSample {
                stack: stack.as_str().to_owned(),
                scale: scale.to_owned(),
                phase: phase.to_owned(),
                ts: ts.to_owned(),
                container: target.service.clone(),
                mem_bytes,
                cpu_usec,
            });
        }
        Ok(out)
    }

    fn sample_docker_stats(
        &mut self,
        stack: StackKind,
        scale: &str,
        phase: &str,
        ts: &str,
    ) -> Result<Vec<ResourceSample>, BenchError> {
        if self.targets.is_empty() {
            return Ok(Vec::new());
        }
        let now = Instant::now();
        let dt_usec = self
            .last_docker_sample
            .map_or(0, |prev| now.duration_since(prev).as_micros() as u64);
        self.last_docker_sample = Some(now);

        let mut cmd = Command::new("docker");
        cmd.args(["stats", "--no-stream", "--format", "json"]);
        for target in &self.targets {
            cmd.arg(&target.container_id);
        }
        let output = cmd.output().map_err(|source| BenchError::Command {
            command: "docker stats".into(),
            message: source.to_string(),
        })?;
        if !output.status.success() {
            return Err(BenchError::Command {
                command: "docker stats".into(),
                message: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }

        let mut by_name: BTreeMap<&str, &ContainerTarget> = BTreeMap::new();
        for target in &self.targets {
            by_name.insert(target.container_name.as_str(), target);
        }

        let mut out = Vec::with_capacity(self.targets.len());
        for line in String::from_utf8_lossy(&output.stdout).lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let parsed = parse_docker_stats_line(trimmed)?;
            let service = by_name
                .get(parsed.name.as_str())
                .map(|t| t.service.clone())
                .or_else(|| {
                    self.targets
                        .iter()
                        .find(|t| t.container_id.starts_with(&parsed.id))
                        .map(|t| t.service.clone())
                })
                .unwrap_or(parsed.name);

            let delta_usec = ((parsed.cpu_percent / 100.0) * (dt_usec as f64)).round() as u64;
            let entry = self
                .docker_cpu_accum_usec
                .entry(service.clone())
                .or_insert(0);
            *entry = entry.saturating_add(delta_usec);

            out.push(ResourceSample {
                stack: stack.as_str().to_owned(),
                scale: scale.to_owned(),
                phase: phase.to_owned(),
                ts: ts.to_owned(),
                container: service,
                mem_bytes: parsed.mem_bytes,
                cpu_usec: *entry,
            });
        }
        Ok(out)
    }
}

fn detect_clk_tck() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(output) = Command::new("getconf").arg("CLK_TCK").output()
            && output.status.success()
            && let Ok(val) = String::from_utf8_lossy(&output.stdout)
                .trim()
                .parse::<u64>()
            && val > 0
        {
            return val;
        }
    }
    100
}

fn sample_self_process_linux(clk_tck: u64) -> Option<(u64, u64)> {
    #[cfg(target_os = "linux")]
    {
        let status = fs::read_to_string("/proc/self/status").ok()?;
        let stat = fs::read_to_string("/proc/self/stat").ok()?;
        let rss = parse_proc_status_rss_bytes(&status)?;
        let ticks = parse_proc_stat_cpu_ticks(&stat)?;
        let cpu_usec = ticks
            .saturating_mul(1_000_000)
            .checked_div(clk_tck.max(1))
            .unwrap_or(0);
        Some((rss, cpu_usec))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = clk_tck;
        None
    }
}

/// Handle to a background 1-second sampling task for a single benchmark phase/round.
pub struct PhaseSamplingHandle {
    stop_tx: Option<oneshot::Sender<()>>,
    join: tokio::task::JoinHandle<Vec<ResourceSample>>,
}

impl PhaseSamplingHandle {
    pub fn start(
        mut sampler: ResourceSampler,
        stack: StackKind,
        scale: String,
        phase: String,
        interval_dur: Duration,
    ) -> Self {
        let (stop_tx, mut stop_rx) = oneshot::channel();
        let join = tokio::spawn(async move {
            let mut collected = Vec::new();
            let mut ticker = tokio::time::interval(interval_dur);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop_rx => {
                        // Capture a final closing snapshot for accurate end-of-phase CPU delta.
                        if let Ok(batch) = sampler.sample_once(stack, &scale, &phase) {
                            collected.extend(batch);
                        }
                        break;
                    }
                    _ = ticker.tick() => {
                        match sampler.sample_once(stack, &scale, &phase) {
                            Ok(batch) => collected.extend(batch),
                            Err(err) => tracing::debug!(error = %err, "resource sample failed"),
                        }
                    }
                }
            }
            collected
        });
        Self {
            stop_tx: Some(stop_tx),
            join,
        }
    }

    pub async fn stop(mut self) -> Vec<ResourceSample> {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        self.join.await.unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cgroup_v2_memory_and_cpu_stat() -> Result<(), BenchError> {
        assert_eq!(parse_cgroup_memory_current("134217728\n")?, 134_217_728);
        assert!(parse_cgroup_memory_current("max\n").is_err());

        let cpu_stat = "\
usage_usec 48291032
user_usec 40123000
system_usec 8168032
nr_periods 100
nr_throttled 2
throttled_usec 5000
";
        assert_eq!(parse_cgroup_cpu_stat(cpu_stat)?, 48_291_032);
        assert!(parse_cgroup_cpu_stat("user_usec 10\n").is_err());

        let proc_cgroup = "0::/system.slice/docker-0123456789abcdef.scope\n";
        assert_eq!(
            parse_proc_cgroup_v2_path(proc_cgroup).as_deref(),
            Some("/system.slice/docker-0123456789abcdef.scope")
        );
        Ok(())
    }

    #[test]
    fn parses_docker_stats_json_and_human_byte_units() -> Result<(), BenchError> {
        let line = r#"{"BlockIO":"0B / 0B","CPUPerc":"142.50%","Container":"abc","ID":"abc123def456","MemPerc":"4.12%","MemUsage":"512.5MiB / 12GiB","Name":"rdl-bench-r-rustfs-1","NetIO":"1kB / 2kB","PIDs":"24"}"#;
        let sample = parse_docker_stats_line(line)?;
        assert_eq!(sample.id, "abc123def456");
        assert_eq!(sample.name, "rdl-bench-r-rustfs-1");
        assert_eq!(sample.mem_bytes, 537_395_200);
        assert!((sample.cpu_percent - 142.5).abs() < 1e-9);

        assert_eq!(parse_human_bytes("0B")?, 0);
        assert_eq!(parse_human_bytes("1KiB")?, 1024);
        assert_eq!(parse_human_bytes("1kB")?, 1000);
        assert_eq!(parse_human_bytes("2.5GiB")?, 2_684_354_560);
        assert_eq!(parse_human_bytes("10MB")?, 10_000_000);
        assert!(parse_human_bytes("10XB").is_err());
        Ok(())
    }

    #[test]
    fn parses_linux_proc_self_rss_and_cpu() {
        let status = "Name:\trdl\nVmSize:\t  500000 kB\nVmRSS:\t   65536 kB\nThreads:\t4\n";
        assert_eq!(parse_proc_status_rss_bytes(status), Some(65_536 * 1024));

        // 1=pid 2=(comm with spaces) 3=state ... 14=utime(250) 15=stime(50)
        let stat = "1234 (rdl bench) R 1 2 3 4 5 6 7 8 9 10 250 50 0 0 20 0 4 0 100";
        assert_eq!(parse_proc_stat_cpu_ticks(stat), Some(300));
    }
}
