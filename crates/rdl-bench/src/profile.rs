use std::{collections::BTreeMap, fs, path::Path};

use rdl_loader::Scale;
use serde::Serialize;

use crate::{BenchError, plan::StackKind};

/// Per-service resource limit within a stack.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ServiceLimit {
    pub cpus: f64,
    pub memory_mb: u64,
}

/// Global and per-stack resource limits parsed from a profile TOML.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ResourceLimits {
    pub cpus: f64,
    pub memory_gb: u64,
    /// Per-stack service allocation: stack name (`r`, `m`, `j`) -> service -> limit.
    pub stacks: BTreeMap<String, BTreeMap<String, ServiceLimit>>,
}

impl ResourceLimits {
    pub fn total_memory_mb(&self) -> u64 {
        self.memory_gb * 1024
    }

    pub fn services_for(&self, stack: StackKind) -> Option<&BTreeMap<String, ServiceLimit>> {
        self.stacks.get(stack.as_str())
    }
}

/// Benchmark execution profile (`bench/profiles/{local,cloud}.toml`).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct BenchProfile {
    pub name: String,
    pub scales: Vec<String>,
    pub warm_rounds: u32,
    pub query_timeout_secs: u64,
    pub idle_wait_secs: u64,
    pub sample_interval_ms: u64,
    pub seed: u64,
    pub limits: ResourceLimits,
}

impl BenchProfile {
    /// Load and validate a profile TOML file from disk.
    pub fn load(path: &Path) -> Result<Self, BenchError> {
        let content = fs::read_to_string(path).map_err(|source| BenchError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        Self::parse(&content)
    }

    /// Parse and validate profile TOML content.
    pub fn parse(content: &str) -> Result<Self, BenchError> {
        let mut name: Option<String> = None;
        let mut scales: Option<Vec<String>> = None;
        let mut warm_rounds: Option<u32> = None;
        let mut query_timeout_secs: Option<u64> = None;
        let mut idle_wait_secs: Option<u64> = None;
        let mut sample_interval_ms: Option<u64> = None;
        let mut seed: Option<u64> = None;
        let mut limit_cpus: Option<f64> = None;
        let mut limit_memory_gb: Option<u64> = None;
        type PendingLimits = BTreeMap<String, BTreeMap<String, (Option<f64>, Option<u64>)>>;
        let mut stacks: PendingLimits = BTreeMap::new();

        let mut section = String::new();

        for (idx, raw_line) in content.lines().enumerate() {
            let line_no = idx + 1;
            let line = strip_toml_comment(raw_line).trim();
            if line.is_empty() {
                continue;
            }
            if let Some(header) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
                section = header.trim().to_owned();
                continue;
            }
            let (key, value) = line.split_once('=').ok_or_else(|| {
                BenchError::Config(format!("line {line_no}: expected key = value"))
            })?;
            let key = key.trim();
            let value = value.trim();

            if section.is_empty() {
                match key {
                    "name" => name = Some(parse_toml_string(value, line_no)?),
                    "scales" => scales = Some(parse_scales_array(value, line_no)?),
                    "warm_rounds" => warm_rounds = Some(parse_u32(value, line_no, key)?),
                    "query_timeout_secs" => {
                        query_timeout_secs = Some(parse_u64(value, line_no, key)?)
                    }
                    "idle_wait_secs" => idle_wait_secs = Some(parse_u64(value, line_no, key)?),
                    "sample_interval_ms" => {
                        sample_interval_ms = Some(parse_u64(value, line_no, key)?)
                    }
                    "seed" => seed = Some(parse_u64(value, line_no, key)?),
                    _ => {
                        return Err(BenchError::Config(format!(
                            "line {line_no}: unknown top-level key `{key}`"
                        )));
                    }
                }
            } else if section == "limits" {
                match key {
                    "cpus" => limit_cpus = Some(parse_f64(value, line_no, key)?),
                    "memory_gb" => limit_memory_gb = Some(parse_u64(value, line_no, key)?),
                    _ => {
                        return Err(BenchError::Config(format!(
                            "line {line_no}: unknown key `{key}` in [limits]"
                        )));
                    }
                }
            } else if let Some(rest) = section.strip_prefix("limits.stacks.") {
                let parts: Vec<&str> = rest.split('.').collect();
                if parts.len() != 2 {
                    return Err(BenchError::Config(format!(
                        "line {line_no}: invalid stack limits table [{section}]"
                    )));
                }
                let stack_name = parts[0].to_owned();
                let service_name = parts[1].to_owned();
                let entry = stacks
                    .entry(stack_name)
                    .or_default()
                    .entry(service_name)
                    .or_insert((None, None));
                match key {
                    "cpus" => entry.0 = Some(parse_f64(value, line_no, key)?),
                    "memory_mb" => entry.1 = Some(parse_u64(value, line_no, key)?),
                    _ => {
                        return Err(BenchError::Config(format!(
                            "line {line_no}: unknown key `{key}` in [{section}]"
                        )));
                    }
                }
            } else {
                return Err(BenchError::Config(format!(
                    "line {line_no}: unknown section [{section}]"
                )));
            }
        }

        let mut parsed_stacks: BTreeMap<String, BTreeMap<String, ServiceLimit>> = BTreeMap::new();
        for (stack_name, services) in stacks {
            let mut map = BTreeMap::new();
            for (svc, (cpus, mem_mb)) in services {
                let cpus = cpus.ok_or_else(|| {
                    BenchError::Config(format!(
                        "missing cpus for stack `{stack_name}` service `{svc}`"
                    ))
                })?;
                let memory_mb = mem_mb.ok_or_else(|| {
                    BenchError::Config(format!(
                        "missing memory_mb for stack `{stack_name}` service `{svc}`"
                    ))
                })?;
                if cpus <= 0.0 || memory_mb == 0 {
                    return Err(BenchError::Config(format!(
                        "invalid zero/negative limit for stack `{stack_name}` service `{svc}`"
                    )));
                }
                map.insert(svc, ServiceLimit { cpus, memory_mb });
            }
            parsed_stacks.insert(stack_name, map);
        }

        let profile = Self {
            name: name.ok_or_else(|| BenchError::Config("missing profile `name`".into()))?,
            scales: scales.ok_or_else(|| BenchError::Config("missing profile `scales`".into()))?,
            warm_rounds: warm_rounds
                .ok_or_else(|| BenchError::Config("missing profile `warm_rounds`".into()))?,
            query_timeout_secs: query_timeout_secs
                .ok_or_else(|| BenchError::Config("missing profile `query_timeout_secs`".into()))?,
            idle_wait_secs: idle_wait_secs.unwrap_or(300),
            sample_interval_ms: sample_interval_ms.unwrap_or(1000),
            seed: seed.ok_or_else(|| BenchError::Config("missing profile `seed`".into()))?,
            limits: ResourceLimits {
                cpus: limit_cpus
                    .ok_or_else(|| BenchError::Config("missing [limits].cpus".into()))?,
                memory_gb: limit_memory_gb
                    .ok_or_else(|| BenchError::Config("missing [limits].memory_gb".into()))?,
                stacks: parsed_stacks,
            },
        };
        profile.validate()?;
        Ok(profile)
    }

    pub fn parsed_scales(&self) -> Result<Vec<Scale>, BenchError> {
        self.scales
            .iter()
            .map(|raw| {
                raw.parse::<Scale>()
                    .map_err(|_| BenchError::Config(format!("unsupported TPC-H scale `{raw}`")))
            })
            .collect()
    }

    /// Ensure all settings are valid and all three stacks share identical total resource limits.
    pub fn validate(&self) -> Result<(), BenchError> {
        if self.scales.is_empty() {
            return Err(BenchError::Config("scales must not be empty".into()));
        }
        let _ = self.parsed_scales()?;
        if self.query_timeout_secs == 0 {
            return Err(BenchError::Config(
                "query_timeout_secs must be positive".into(),
            ));
        }
        if self.sample_interval_ms == 0 {
            return Err(BenchError::Config(
                "sample_interval_ms must be positive".into(),
            ));
        }
        if self.limits.cpus <= 0.0 || self.limits.memory_gb == 0 {
            return Err(BenchError::Config(
                "limits.cpus and limits.memory_gb must be positive".into(),
            ));
        }

        let expected_mem = self.limits.total_memory_mb();
        for stack in ["r", "m", "j"] {
            let services = self.limits.stacks.get(stack).ok_or_else(|| {
                BenchError::Config(format!("missing [limits.stacks.{stack}.*] definitions"))
            })?;
            let cpu_sum: f64 = services.values().map(|s| s.cpus).sum();
            let mem_sum: u64 = services.values().map(|s| s.memory_mb).sum();
            if (cpu_sum - self.limits.cpus).abs() > 1e-6 {
                return Err(BenchError::Config(format!(
                    "stack `{stack}` service CPUs sum to {cpu_sum}, expected {}",
                    self.limits.cpus
                )));
            }
            if mem_sum != expected_mem {
                return Err(BenchError::Config(format!(
                    "stack `{stack}` service memory sums to {mem_sum} MiB, expected {expected_mem} MiB"
                )));
            }
        }
        Ok(())
    }

    /// Generate a Docker Compose override YAML string setting `cpus` and `mem_limit`
    /// for each containerized service of `stack`.
    pub fn compose_limits_yaml(&self, stack: StackKind) -> Result<String, BenchError> {
        let services = self.limits.services_for(stack).ok_or_else(|| {
            BenchError::Config(format!("no limits defined for stack {}", stack.as_str()))
        })?;
        let container_services: &[&str] = match stack {
            StackKind::R => &["rustfs", "lakekeeper", "postgres"],
            StackKind::M => &["minio", "lakekeeper", "postgres"],
            StackKind::J => &["minio", "hive-metastore", "postgres", "spark"],
        };
        let mut yaml = String::from("services:\n");
        for service in container_services {
            let limit = services.get(*service).ok_or_else(|| {
                BenchError::Config(format!(
                    "missing limit for stack {} service `{service}`",
                    stack.as_str()
                ))
            })?;
            yaml.push_str(&format!(
                "  {service}:\n    cpus: {:.2}\n    mem_limit: {}m\n",
                limit.cpus, limit.memory_mb
            ));
        }
        Ok(yaml)
    }
}

pub(crate) fn strip_toml_comment(line: &str) -> &str {
    let mut in_string = false;
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
        } else if ch == '"' {
            in_string = true;
        } else if ch == '#' {
            return &line[..idx];
        }
    }
    line
}

pub(crate) fn parse_toml_string(value: &str, line_no: usize) -> Result<String, BenchError> {
    let inner = value
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .ok_or_else(|| {
            BenchError::Config(format!("line {line_no}: expected double-quoted string"))
        })?;
    Ok(inner.to_owned())
}

fn parse_scales_array(value: &str, line_no: usize) -> Result<Vec<String>, BenchError> {
    let inner = value
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or_else(|| BenchError::Config(format!("line {line_no}: expected array [...]")))?;
    let mut out = Vec::new();
    for item in inner.split(',') {
        let token = item.trim().trim_matches('"');
        if token.is_empty() {
            continue;
        }
        out.push(token.to_owned());
    }
    Ok(out)
}

fn parse_u32(value: &str, line_no: usize, key: &str) -> Result<u32, BenchError> {
    value
        .replace('_', "")
        .parse::<u32>()
        .map_err(|_| BenchError::Config(format!("line {line_no}: invalid u32 for `{key}`")))
}

fn parse_u64(value: &str, line_no: usize, key: &str) -> Result<u64, BenchError> {
    value
        .replace('_', "")
        .parse::<u64>()
        .map_err(|_| BenchError::Config(format!("line {line_no}: invalid u64 for `{key}`")))
}

fn parse_f64(value: &str, line_no: usize, key: &str) -> Result<f64, BenchError> {
    value
        .replace('_', "")
        .parse::<f64>()
        .map_err(|_| BenchError::Config(format!("line {line_no}: invalid float for `{key}`")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repo_local_and_cloud_profiles_parse_and_validate() -> Result<(), BenchError> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let local = BenchProfile::load(&repo.join("bench/profiles/local.toml"))?;
        assert_eq!(local.name, "local");
        assert_eq!(local.scales, vec!["1"]);
        assert_eq!(local.warm_rounds, 5);
        assert_eq!(local.query_timeout_secs, 600);
        assert_eq!(local.idle_wait_secs, 300);
        assert_eq!(local.limits.cpus, 4.0);
        assert_eq!(local.limits.memory_gb, 12);

        let cloud = BenchProfile::load(&repo.join("bench/profiles/cloud.toml"))?;
        assert_eq!(cloud.name, "cloud");
        assert_eq!(cloud.scales, vec!["1", "10"]);
        assert_eq!(cloud.warm_rounds, 5);
        assert_eq!(cloud.query_timeout_secs, 600);
        assert_eq!(cloud.limits.cpus, 8.0);
        assert_eq!(cloud.limits.memory_gb, 28);

        let j_yaml = local.compose_limits_yaml(StackKind::J)?;
        assert!(j_yaml.contains("spark:"));
        assert!(j_yaml.contains("mem_limit: 8192m"));
        assert!(j_yaml.contains("hive-metastore:"));
        Ok(())
    }

    #[test]
    fn rejects_unequal_stack_limits() {
        let bad = r#"
name = "bad"
scales = [1]
warm_rounds = 5
query_timeout_secs = 600
seed = 1
[limits]
cpus = 4.0
memory_gb = 12
[limits.stacks.r.rustfs]
cpus = 4.0
memory_mb = 12288
[limits.stacks.m.minio]
cpus = 4.0
memory_mb = 12288
[limits.stacks.j.spark]
cpus = 4.0
memory_mb = 16384
"#;
        assert!(BenchProfile::parse(bad).is_err());
    }
}
