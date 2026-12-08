use std::{collections::BTreeMap, fs, path::Path};

use rdl_loader::Scale;
use serde::{Deserialize, Serialize};

use crate::{BenchError, plan::StackKind};

/// Per-service resource limit within a stack.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceLimit {
    pub cpus: f64,
    pub memory_mb: u64,
}

/// Global and per-stack resource limits parsed from a profile TOML.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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

    pub fn service_limit(
        &self,
        stack: StackKind,
        service: &str,
    ) -> Result<&ServiceLimit, BenchError> {
        self.services_for(stack)
            .and_then(|services| services.get(service))
            .ok_or_else(|| {
                BenchError::Config(format!(
                    "missing [limits.stacks.{}.{service}] definition in profile",
                    stack.as_str()
                ))
            })
    }
}

/// Bank-workload settings (`[bank]` in the profile). Only the `r/spill` configuration uses them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BankSettings {
    /// DataFusion memory-pool limit for `r/spill`, as a fraction of the profile's
    /// `[limits.stacks.r.datafusion].memory_mb`. The same fraction applies to every scale.
    pub spill_memory_fraction: f64,
    /// Spill directory inside the DataFusion worker container.
    pub spill_dir: String,
}

impl BankSettings {
    /// Memory-pool size in bytes for a DataFusion container limit in MiB.
    pub fn spill_pool_bytes(&self, datafusion_memory_mb: u64) -> u64 {
        (datafusion_memory_mb as f64 * 1_048_576.0 * self.spill_memory_fraction) as u64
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
    /// `[bank]` settings; omitted from the manifest of TPC-H runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bank: Option<BankSettings>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ScaleValue {
    Int(u64),
    Float(f64),
    Str(String),
}

impl ScaleValue {
    fn into_string(self) -> String {
        match self {
            Self::Int(v) => v.to_string(),
            Self::Float(v) => v.to_string(),
            Self::Str(s) => s,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBenchProfile {
    name: String,
    scales: Vec<ScaleValue>,
    warm_rounds: u32,
    query_timeout_secs: u64,
    #[serde(default = "default_idle_wait_secs")]
    idle_wait_secs: u64,
    #[serde(default = "default_sample_interval_ms")]
    sample_interval_ms: u64,
    seed: u64,
    limits: ResourceLimits,
    #[serde(default)]
    bank: Option<BankSettings>,
}

const fn default_idle_wait_secs() -> u64 {
    300
}

const fn default_sample_interval_ms() -> u64 {
    1000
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

    /// Parse and validate profile TOML content using the `toml` crate.
    pub fn parse(content: &str) -> Result<Self, BenchError> {
        let raw: RawBenchProfile = toml::from_str(content)
            .map_err(|err| BenchError::Config(format!("invalid profile TOML: {err}")))?;
        let profile = Self {
            name: raw.name,
            scales: raw
                .scales
                .into_iter()
                .map(ScaleValue::into_string)
                .collect(),
            warm_rounds: raw.warm_rounds,
            query_timeout_secs: raw.query_timeout_secs,
            idle_wait_secs: raw.idle_wait_secs,
            sample_interval_ms: raw.sample_interval_ms,
            seed: raw.seed,
            limits: raw.limits,
            bank: raw.bank,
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

        if let Some(bank) = &self.bank
            && !(bank.spill_memory_fraction > 0.0 && bank.spill_memory_fraction <= 1.0)
        {
            return Err(BenchError::Config(
                "bank.spill_memory_fraction must be in (0, 1]".into(),
            ));
        }
        let expected_mem = self.limits.total_memory_mb();
        for stack in ["r", "m", "j"] {
            let services = self.limits.stacks.get(stack).ok_or_else(|| {
                BenchError::Config(format!("missing [limits.stacks.{stack}.*] definitions"))
            })?;
            for (svc, limit) in services {
                if !limit.cpus.is_finite() || limit.cpus <= 0.0 || limit.memory_mb == 0 {
                    return Err(BenchError::Config(format!(
                        "invalid limit for stack `{stack}` service `{svc}`"
                    )));
                }
            }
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
    /// for each compose-managed service of `stack`.
    ///
    /// Note: For Stack R and Stack M, the `datafusion` limit is enforced on the dedicated
    /// `rdl-bench-<stack>-datafusion` Docker container launched via `docker run --cpus ... --memory ...`.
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

        let df = local.limits.service_limit(StackKind::R, "datafusion")?;
        assert_eq!(df.cpus, 2.5);
        assert_eq!(df.memory_mb, 8192);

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
