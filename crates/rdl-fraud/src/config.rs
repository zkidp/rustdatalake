//! `bench/fraud/profiles/*.toml` and `bench/fraud/groups/<name>/group.toml`.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::{
    FraudError, Result, reference::AlertThresholds, rules::RuleConfig, source::SyntheticConfig,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CpuLayout {
    /// cpuset for every container of the stack under test (engine, broker, Redis) and the
    /// built-in reference engine.
    pub stack: String,
    /// CPUs for the load generator and the decision service (`taskset -c`).
    pub load: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RunSettings {
    pub rates: Vec<u32>,
    pub warmup_secs: u64,
    pub measure_secs: u64,
    /// Maximum time to wait for the store to stop changing after the load ends.
    pub settle_timeout_secs: u64,
    /// The store is settled after this many identical consecutive exports (2 s apart).
    pub settle_stable_polls: u32,
    /// W2: keep consuming alerts this long after the last transfer was sent.
    pub alert_drain_secs: u64,
    /// Offline decision check sample size.
    pub offline_decisions: usize,
    /// Per-request client timeout; a timed-out request is recorded with this latency.
    pub request_timeout_ms: u64,
    pub serve_port: u16,
    /// Connections per store pool in the decision service.
    pub store_pool: usize,
}

impl Default for RunSettings {
    fn default() -> Self {
        Self {
            rates: vec![500, 1_000, 2_000, 5_000, 10_000],
            warmup_secs: 300,
            measure_secs: 600,
            settle_timeout_secs: 300,
            settle_stable_polls: 3,
            alert_drain_secs: 30,
            offline_decisions: 10_000,
            request_timeout_ms: 10_000,
            serve_port: 18_080,
            store_pool: 4,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProbeSettings {
    pub accounts: u32,
    pub interval_ms: u64,
    pub poll_ms: u64,
    pub timeout_ms: u64,
}

impl Default for ProbeSettings {
    fn default() -> Self {
        Self {
            accounts: 1_000,
            interval_ms: 1_000,
            poll_ms: 5,
            timeout_ms: 30_000,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RisingWaveTunedSettings {
    pub barrier_interval_ms: Option<u64>,
    pub checkpoint_frequency: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RisingWaveSettings {
    pub tuned: RisingWaveTunedSettings,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FraudProfile {
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// Which entry of `layouts` is used unless `--layout` overrides it.
    pub default_layout: String,
    pub layouts: BTreeMap<String, CpuLayout>,
    /// Memory limits (docker `mem_limit` syntax) exported to compose as
    /// `RDL_FRAUD_MEM_<KEY>` (upper-cased).
    #[serde(default)]
    pub memory: BTreeMap<String, String>,
    #[serde(default)]
    pub run: RunSettings,
    #[serde(default)]
    pub probe: ProbeSettings,
    #[serde(default)]
    pub w1: RuleConfig,
    #[serde(default)]
    pub w2: AlertThresholds,
    #[serde(default)]
    pub synthetic: SyntheticConfig,
    #[serde(default)]
    pub risingwave: RisingWaveSettings,
}

impl FraudProfile {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).map_err(|e| FraudError::io(path, e))?;
        let p: Self = toml::from_str(&text)
            .map_err(|e| FraudError::Config(format!("{}: {e}", path.display())))?;
        if !p.layouts.contains_key(&p.default_layout) {
            return Err(FraudError::Config(format!(
                "{}: default_layout {:?} is not in [layouts]",
                path.display(),
                p.default_layout
            )));
        }
        Ok(p)
    }

    pub fn layout(&self, name: Option<&str>) -> Result<&CpuLayout> {
        let key = name.unwrap_or(&self.default_layout);
        self.layouts
            .get(key)
            .ok_or_else(|| FraudError::Config(format!("unknown CPU layout {key:?}")))
    }

    /// Path of a profile by name under the repository.
    pub fn path_for(repo_root: &Path, name: &str) -> PathBuf {
        if name.ends_with(".toml") {
            PathBuf::from(name)
        } else {
            repo_root
                .join("bench")
                .join("fraud")
                .join("profiles")
                .join(format!("{name}.toml"))
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BrokerKind {
    Redpanda,
    Kafka,
}

impl BrokerKind {
    /// Compose service name in `bench/fraud/compose.yaml`.
    pub const fn service(self) -> &'static str {
        match self {
            Self::Redpanda => "redpanda",
            Self::Kafka => "kafka",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StoreKind {
    Redis,
    Pg,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ReadyCheck {
    /// TCP connect succeeds.
    Tcp { address: String },
    /// HTTP GET returns 2xx.
    Http { url: String },
    /// Command exits 0 (argv, run in the group directory).
    Command { argv: Vec<String> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupConfig {
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// Workloads this group implements.
    pub workloads: Vec<String>,
    pub broker: BrokerKind,
    pub feature_store: StoreKind,
    /// Store URL as seen from the host (decision service, checker, probes).
    #[serde(default)]
    pub store_url: Option<String>,
    /// Group compose file, relative to the group directory.
    #[serde(default)]
    pub compose: Option<String>,
    /// Services of the group compose file to start (all when empty).
    #[serde(default)]
    pub services: Vec<String>,
    /// Built-in engine run by the harness instead of containers (`ref` only).
    #[serde(default)]
    pub builtin_engine: Option<String>,
    #[serde(default)]
    pub ready: Vec<ReadyCheck>,
    #[serde(default = "default_ready_timeout")]
    pub ready_timeout_secs: u64,
    /// Commands run after the services are ready and the topics exist (argv each).
    #[serde(default)]
    pub setup: Vec<Vec<String>>,
    /// Extra environment for compose and setup commands.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

fn default_ready_timeout() -> u64 {
    300
}

impl GroupConfig {
    pub fn dir(repo_root: &Path, name: &str) -> PathBuf {
        repo_root
            .join("bench")
            .join("fraud")
            .join("groups")
            .join(name)
    }

    pub fn load(repo_root: &Path, name: &str) -> Result<(Self, PathBuf)> {
        let dir = Self::dir(repo_root, name);
        let path = dir.join("group.toml");
        let text = std::fs::read_to_string(&path).map_err(|e| FraudError::io(&path, e))?;
        let g: Self = toml::from_str(&text)
            .map_err(|e| FraudError::Config(format!("{}: {e}", path.display())))?;
        if g.name != name {
            return Err(FraudError::Config(format!(
                "{}: name {:?} does not match directory {name:?}",
                path.display(),
                g.name
            )));
        }
        Ok((g, dir))
    }

    pub fn store_url(&self) -> String {
        self.store_url
            .clone()
            .unwrap_or_else(|| match self.feature_store {
                StoreKind::Redis => "redis://127.0.0.1:6379".into(),
                StoreKind::Pg => "pg://root@127.0.0.1:4566/dev".into(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repository_profile_and_ref_group_parse() -> Result<()> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let p = FraudProfile::load(&FraudProfile::path_for(&root, "rdl-dev2"))?;
        assert_eq!(p.name, "rdl-dev2");
        let l4 = p.layout(None)?;
        assert!(!l4.stack.is_empty() && !l4.load.is_empty());
        assert!(p.layout(Some("vcpu8")).is_ok());
        assert_eq!(p.w2, AlertThresholds::default());
        assert_eq!(p.run.rates[0], 500);
        let (g, _) = GroupConfig::load(&root, "ref")?;
        assert_eq!(g.builtin_engine.as_deref(), Some("ref"));
        assert_eq!(g.feature_store, StoreKind::Redis);
        assert_eq!(g.broker, BrokerKind::Redpanda);
        Ok(())
    }

    #[test]
    fn ready_checks_parse() -> Result<()> {
        let g: GroupConfig = toml::from_str(
            r#"
            name = "x"
            workloads = ["w1"]
            broker = "kafka"
            feature_store = "pg"
            [[ready]]
            kind = "tcp"
            address = "127.0.0.1:4566"
            [[ready]]
            kind = "command"
            argv = ["true"]
            "#,
        )
        .map_err(|e| FraudError::Config(e.to_string()))?;
        assert_eq!(g.ready.len(), 2);
        assert_eq!(g.store_url(), "pg://root@127.0.0.1:4566/dev");
        Ok(())
    }

    #[test]
    fn revision_2_and_3_profiles_parse() -> Result<()> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let l1 = FraudProfile::load(&FraudProfile::path_for(&root, "rdl-dev3-cache-l1"))?;
        assert_eq!(
            l1.memory.get("rw_compute").map(String::as_str),
            Some("2176m")
        );
        assert_eq!(
            l1.memory.get("rw_compute_bytes").map(String::as_str),
            Some("2147483648")
        );
        assert_eq!(
            l1.memory.get("rw_block_cache_mb").map(String::as_str),
            Some("640")
        );
        let l2 = FraudProfile::load(&FraudProfile::path_for(&root, "rdl-dev3-cache-l2"))?;
        assert_eq!(
            l2.memory.get("rw_compute").map(String::as_str),
            Some("3328m")
        );
        assert_eq!(
            l2.memory.get("rw_compute_bytes").map(String::as_str),
            Some("3355443200")
        );
        assert_eq!(
            l2.memory.get("rw_block_cache_mb").map(String::as_str),
            Some("1792")
        );
        let rfs = FraudProfile::load(&FraudProfile::path_for(&root, "rdl-dev3-rustfs"))?;
        assert_eq!(
            rfs.memory.get("rw_rustfs").map(String::as_str),
            Some("1536m")
        );
        assert_eq!(rfs.risingwave.tuned.barrier_interval_ms, Some(250));
        assert_eq!(rfs.risingwave.tuned.checkpoint_frequency, Some(1));
        let neu = FraudProfile::load(&FraudProfile::path_for(&root, "rdl-dev3-rustfs-neutral"))?;
        assert_eq!(
            neu.memory.get("rw_rustfs").map(String::as_str),
            Some("1152m")
        );
        assert_eq!(
            neu.memory.get("rw_rdl_compactor").map(String::as_str),
            Some("256m")
        );
        assert_eq!(
            neu.memory.get("rw_lakekeeper").map(String::as_str),
            Some("256m")
        );
        assert_eq!(neu.risingwave.tuned.barrier_interval_ms, Some(250));
        assert_eq!(neu.risingwave.tuned.checkpoint_frequency, Some(1));
        Ok(())
    }
}
