//! T33 end-to-end test of the fraud harness with the built-in `ref` group and the synthetic
//! source: W1 at 500 TPS × 60 s and W2 at 1000 events/s × 60 s, every consistency check MATCH.
//!
//! Run only on `rdl-dev2`, inside `/tmp/rdl-docker.lock`:
//! `cargo test -p rdl-cli --test it_fraud_ref -- --ignored --nocapture`, then
//! `docker compose -p rdl-fraud -f bench/fraud/compose.yaml --profile redpanda --profile redis down -v --remove-orphans`.
//! Environment: `RDL_IT_FRAUD_WARMUP` (default 10 s), `RDL_IT_FRAUD_DURATION` (default 60 s).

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

fn run_group(repo: &Path, out: &Path, workload: &str, rate: &str) -> Result<()> {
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
            "ref",
            "--source",
            "synthetic",
            "--workload",
            workload,
            "--rates",
            rate,
        ])
        .arg("--warmup")
        .arg(env_u64("RDL_IT_FRAUD_WARMUP", 10).to_string())
        .arg("--duration")
        .arg(env_u64("RDL_IT_FRAUD_DURATION", 60).to_string())
        .arg("--output")
        .arg(out)
        .status()
        .context("run rdl bench fraud run")?;
    println!(
        "{workload} @ {rate}: {:.1} s",
        start.elapsed().as_secs_f64()
    );
    ensure!(
        status.success(),
        "rdl bench fraud run --workload {workload} failed"
    );
    let checks = std::fs::read_to_string(out.join("fraud_check.csv"))?;
    print!("{checks}");
    for line in checks.lines().skip(1) {
        ensure!(line.ends_with(",MATCH"), "check row not MATCH: {line}");
    }
    for f in [
        "fraud_throughput.csv",
        "fraud_latency.csv",
        "fraud_freshness.csv",
        "fraud_alerts.csv",
        "fraud_detection.csv",
    ] {
        if let Ok(t) = std::fs::read_to_string(out.join(f)) {
            println!("--- {f}\n{t}");
        }
    }
    let tp = std::fs::read_to_string(out.join("fraud_throughput.csv"))?;
    ensure!(tp.lines().count() == 2, "expected one throughput row");
    ensure!(out.join("resources.csv").is_file() && out.join("manifest.json").is_file());
    Ok(())
}

#[test]
#[ignore = "needs Docker; run on rdl-dev2 inside /tmp/rdl-docker.lock"]
fn it_fraud_ref() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let _cleanup = Cleanup(repo.clone());
    let out = tempfile::tempdir()?;
    let w1 = out.path().join("w1");
    run_group(&repo, &w1, "w1", "500")?;
    let fresh = std::fs::read_to_string(w1.join("fraud_freshness.csv"))?;
    ensure!(fresh.lines().count() == 2, "missing freshness row");
    let w2 = out.path().join("w2");
    run_group(&repo, &w2, "w2", "1000")?;
    let alerts = std::fs::read_to_string(w2.join("fraud_alerts.csv"))?;
    ensure!(
        alerts.lines().count() == 4,
        "expected three alert rule rows"
    );
    if let Ok(keep) = std::env::var("RDL_IT_FRAUD_KEEP") {
        let dest = PathBuf::from(keep);
        for (src, name) in [(&w1, "w1"), (&w2, "w2")] {
            let d = dest.join(name);
            std::fs::create_dir_all(&d)?;
            for e in std::fs::read_dir(src)? {
                let e = e?;
                if e.file_type()?.is_file() {
                    std::fs::copy(e.path(), d.join(e.file_name()))?;
                }
            }
        }
    }
    Ok(())
}
