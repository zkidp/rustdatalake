//! T36 end-to-end consistency test for the Flink baseline groups (`f-default`, `f-tuned`,
//! `f-tuned-kafka`): runs W1 and W2 at 500 TPS with the synthetic source and verifies every
//! feature table, alert stream, offline decision check, and Flink REST API metrics output.
//!
//! Run only on `rdl-dev3` (or `rdl-dev2`) inside `/tmp/rdl-docker.lock`:
//! `cargo test -p rdl-cli --test it_fraud_flink -- --ignored --nocapture`
//! Environment overrides:
//! - `RDL_IT_FLINK_PROFILE` (default `rdl-dev3`)
//! - `RDL_IT_FLINK_GROUPS` (default `f-default,f-tuned,f-tuned-kafka`)
//! - `RDL_IT_FLINK_WARMUP` (default `15` s)
//! - `RDL_IT_FLINK_DURATION` (default `60` s)

use std::{
    path::{Path, PathBuf},
    process::Command,
    time::Instant,
};

use anyhow::{Context, Result, ensure};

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
                "bench/fraud/groups/f-default/compose.yaml",
                "--profile",
                "redpanda",
                "--profile",
                "kafka",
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

fn run_one(repo: &Path, out: &Path, profile: &str, group: &str, workload: &str) -> Result<()> {
    std::fs::create_dir_all(out)?;
    let start = Instant::now();
    let status = Command::new(env!("CARGO_BIN_EXE_rdl"))
        .current_dir(repo)
        .env("RDL_FRAUD_FLINK_METRICS_DIR", out)
        .arg("--project-dir")
        .arg(repo)
        .args([
            "bench",
            "fraud",
            "run",
            "--group",
            group,
            "--profile",
            profile,
            "--source",
            "synthetic",
            "--workload",
            workload,
            "--rates",
            "500",
        ])
        .arg("--warmup")
        .arg(env_u64("RDL_IT_FLINK_WARMUP", 15).to_string())
        .arg("--duration")
        .arg(env_u64("RDL_IT_FLINK_DURATION", 60).to_string())
        .arg("--output")
        .arg(out)
        .status()
        .with_context(|| {
            format!("run rdl bench fraud run --group {group} --workload {workload}")
        })?;
    println!(
        "{group}/{workload} @ 500: {:.1} s",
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
    println!("--- {group}/{workload} throughput\n{tp}");
    ensure!(tp.lines().count() == 2, "expected one throughput row");
    if workload == "w1" {
        let last = tp.lines().nth(1).unwrap_or("");
        ensure!(
            last.contains(",MATCH,MATCH ("),
            "expected MATCH and offline decisions MATCH in throughput row: {last}"
        );
    }
    ensure!(
        out.join("flink_metrics_latest.json").is_file(),
        "missing Flink REST API metrics summary in {}",
        out.display()
    );
    Ok(())
}

#[test]
#[ignore = "needs Docker and Flink/HMS images; run on rdl-dev3 inside /tmp/rdl-docker.lock"]
fn it_fraud_flink() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let _cleanup = Cleanup(repo.clone());
    let profile = std::env::var("RDL_IT_FLINK_PROFILE").unwrap_or_else(|_| "rdl-dev3".into());
    let groups_raw = std::env::var("RDL_IT_FLINK_GROUPS")
        .unwrap_or_else(|_| "f-default,f-tuned,f-tuned-kafka".into());
    let out = tempfile::tempdir()?;
    for group in groups_raw
        .split(',')
        .map(str::trim)
        .filter(|g| !g.is_empty())
    {
        for workload in ["w1", "w2"] {
            let dir = out.path().join(format!("{group}_{workload}"));
            run_one(&repo, &dir, &profile, group, workload)?;
        }
    }
    Ok(())
}
