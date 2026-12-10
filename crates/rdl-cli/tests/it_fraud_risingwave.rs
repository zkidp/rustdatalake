//! T34 end-to-end test of the RisingWave R-stack fraud benchmark groups (`r-direct-default`,
//! `r-direct-tuned`, `r-redis`): validates profile/group configuration parsing (unit test) and
//! runs W1 + W2 synthetic consistency checks (`#[ignore]`, needs Docker).
//!
//! Run only on `rdl-dev2` or `rdl-dev3`, inside `/tmp/rdl-docker.lock`:
//! `cargo test -p rdl-cli --test it_fraud_risingwave -- --ignored --nocapture`, then
//! `docker compose -p rdl-fraud -f bench/fraud/compose.yaml -f bench/fraud/groups/r-redis/compose.yaml --profile redpanda --profile redis down -v --remove-orphans`.
//! Environment:
//! - `RDL_IT_FRAUD_WARMUP` (default 15 s)
//! - `RDL_IT_FRAUD_DURATION` (default 60 s)
//! - `RDL_IT_FRAUD_PROFILE` (default `rdl-dev2`)
//! - `RDL_IT_FRAUD_GROUPS` (default `r-direct-default,r-direct-tuned,r-redis`)
//! - `RDL_IT_FRAUD_RATE` (default `500`)

use std::{
    path::{Path, PathBuf},
    process::Command,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use rdl_fraud::config::{BrokerKind, FraudProfile, GroupConfig, StoreKind};

const R_GROUPS: [&str; 3] = ["r-direct-default", "r-direct-tuned", "r-redis"];

struct Cleanup(PathBuf);

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .current_dir(&self.0)
            .args([
                "compose",
                "-p",
                "rdl-fraud",
                "-f",
                "bench/fraud/compose.yaml",
                "-f",
                "bench/fraud/groups/r-redis/compose.yaml",
                "--profile",
                "redpanda",
                "--profile",
                "redis",
                "down",
                "-v",
                "--remove-orphans",
            ])
            .status();
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn repo_root() -> Result<PathBuf> {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .context("resolve repository root")
}

#[test]
fn fraud_risingwave_groups_and_profiles_parse() -> Result<()> {
    let root = repo_root()?;
    for profile_name in ["rdl-dev2", "rdl-dev3"] {
        let p = FraudProfile::load(&FraudProfile::path_for(&root, profile_name))
            .with_context(|| format!("load profile {profile_name}"))?;
        assert_eq!(p.name, profile_name);
        for key in [
            "rw_meta",
            "rw_compute",
            "rw_compute_bytes",
            "rw_frontend",
            "rw_frontend_bytes",
            "rw_compactor",
            "rw_compactor_bytes",
            "rw_postgres",
            "rw_rustfs",
            "rw_lakekeeper",
            "rw_rdl_compactor",
            "rw_parallelism",
            "rw_reserved_bytes",
            "rw_block_cache_mb",
            "rw_meta_cache_mb",
            "rw_shared_buffer_mb",
        ] {
            ensure!(
                p.memory.contains_key(key),
                "profile {profile_name} missing [memory].{key}"
            );
        }
    }

    for sql in [
        "00_tune.sql",
        "01_sources.sql",
        "02_views.sql",
        "02b_tuned_index.sql",
        "03_lakehouse_sinks.sql",
        "04_redis_sinks.sql",
    ] {
        ensure!(
            root.join("bench/fraud/r").join(sql).is_file(),
            "missing shared RisingWave SQL file bench/fraud/r/{sql}"
        );
    }

    for name in R_GROUPS {
        let (g, dir) = GroupConfig::load(&root, name)?;
        assert_eq!(g.name, name);
        assert_eq!(g.broker, BrokerKind::Redpanda);
        assert_eq!(g.workloads, vec!["w1", "w2"]);
        let expected_store = if name == "r-redis" {
            StoreKind::Redis
        } else {
            StoreKind::Pg
        };
        assert_eq!(g.feature_store, expected_store);
        let compose = g.compose.as_deref().context("missing compose in group")?;
        ensure!(
            dir.join(compose).is_file(),
            "missing compose file for {name}"
        );
        ensure!(!g.ready.is_empty(), "missing readiness checks for {name}");
        ensure!(!g.setup.is_empty(), "missing setup commands for {name}");
    }
    Ok(())
}

fn run_group(
    repo: &Path,
    out: &Path,
    group: &str,
    workload: &str,
    rate: &str,
    profile: &str,
) -> Result<()> {
    let start = Instant::now();
    let status = Command::new(env!("CARGO_BIN_EXE_rdl"))
        .current_dir(repo)
        .arg("--project-dir")
        .arg(repo)
        .args([
            "bench",
            "fraud",
            "run",
            "--group",
            group,
            "--source",
            "synthetic",
            "--workload",
            workload,
            "--rates",
            rate,
            "--profile",
            profile,
        ])
        .arg("--warmup")
        .arg(env_u64("RDL_IT_FRAUD_WARMUP", 15).to_string())
        .arg("--duration")
        .arg(env_u64("RDL_IT_FRAUD_DURATION", 60).to_string())
        .arg("--output")
        .arg(out)
        .status()
        .with_context(|| format!("run rdl bench fraud run --group {group}"))?;
    println!(
        "{group} {workload} @ {rate}: {:.1} s",
        start.elapsed().as_secs_f64()
    );
    ensure!(
        status.success(),
        "rdl bench fraud run --group {group} --workload {workload} failed"
    );
    let checks = std::fs::read_to_string(out.join("fraud_check.csv"))?;
    print!("{checks}");
    for line in checks.lines().skip(1) {
        ensure!(line.ends_with(",MATCH"), "check row not MATCH: {line}");
    }
    let tp = std::fs::read_to_string(out.join("fraud_throughput.csv"))?;
    ensure!(tp.lines().count() == 2, "expected one throughput row");
    ensure!(out.join("resources.csv").is_file() && out.join("manifest.json").is_file());
    Ok(())
}

#[test]
#[ignore = "needs Docker; run on rdl-dev2 or rdl-dev3 inside /tmp/rdl-docker.lock"]
fn it_fraud_risingwave() -> Result<()> {
    let repo = repo_root()?;
    let _cleanup = Cleanup(repo.clone());
    let profile = std::env::var("RDL_IT_FRAUD_PROFILE").unwrap_or_else(|_| "rdl-dev2".into());
    let rate = std::env::var("RDL_IT_FRAUD_RATE").unwrap_or_else(|_| "500".into());
    let groups_raw = std::env::var("RDL_IT_FRAUD_GROUPS").unwrap_or_else(|_| R_GROUPS.join(","));
    let out = tempfile::tempdir()?;

    for group in groups_raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let w1 = out.path().join(format!("{group}_w1"));
        run_group(&repo, &w1, group, "w1", &rate, &profile)?;
        let fresh = std::fs::read_to_string(w1.join("fraud_freshness.csv"))?;
        ensure!(
            fresh.lines().count() == 2,
            "missing freshness row for {group}"
        );

        let w2 = out.path().join(format!("{group}_w2"));
        run_group(&repo, &w2, group, "w2", &rate, &profile)?;
        let alerts = std::fs::read_to_string(w2.join("fraud_alerts.csv"))?;
        ensure!(
            alerts.lines().count() == 4,
            "expected three alert rule rows for {group}"
        );
    }
    Ok(())
}
