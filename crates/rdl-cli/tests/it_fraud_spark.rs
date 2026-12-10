//! T35 end-to-end integration test for the Spark 4.1.4 Structured Streaming fraud baseline
//! (`j-tuned`, `j-default`, `j-tuned-kafka`): synthetic W1 and W2 at 500 TPS, verifying
//! bucket/dedup/alert consistency and offline decision consistency all MATCH.
//!
//! Run manually on `rdl-dev2` or `rdl-dev3`, inside `/tmp/rdl-docker.lock`:
//! `cargo test --release -p rdl-cli --test it_fraud_spark -- --ignored --nocapture`
//! followed by compose cleanup:
//! `docker compose -p rdl-fraud -f bench/fraud/compose.yaml -f bench/fraud/groups/j-tuned/compose.yaml --profile redpanda --profile kafka --profile redis down -v --remove-orphans`.
//!
//! Environment overrides:
//! - `RDL_IT_FRAUD_SPARK_GROUPS` (default `j-tuned`; comma-separated e.g. `j-default,j-tuned,j-tuned-kafka`)
//! - `RDL_IT_FRAUD_PROFILE` (default `rdl-dev2`; set `rdl-dev3` on 8 vCPU test machine)
//! - `RDL_IT_FRAUD_WARMUP` (default `15` s)
//! - `RDL_IT_FRAUD_DURATION` (default `30` s)

use std::{
    path::{Path, PathBuf},
    process::Command,
    time::Instant,
};

use anyhow::{Context, Result, ensure};

struct Cleanup {
    repo: PathBuf,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .current_dir(&self.repo)
            .args([
                "compose",
                "-p",
                "rdl-fraud",
                "-f",
                "bench/fraud/compose.yaml",
                "-f",
                "bench/fraud/groups/j-tuned/compose.yaml",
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

fn run_group_workload(
    repo: &Path,
    out: &Path,
    group: &str,
    profile: &str,
    workload: &str,
    rate: &str,
) -> Result<()> {
    let metrics_dir = out.join("spark_metrics");
    std::fs::create_dir_all(&metrics_dir)?;
    let start = Instant::now();
    let status = Command::new(env!("CARGO_BIN_EXE_rdl"))
        .current_dir(repo)
        .env("RDL_SPARK_METRICS_DIR", &metrics_dir)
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
            rate,
        ])
        .arg("--warmup")
        .arg(env_u64("RDL_IT_FRAUD_WARMUP", 15).to_string())
        .arg("--duration")
        .arg(env_u64("RDL_IT_FRAUD_DURATION", 30).to_string())
        .arg("--output")
        .arg(out)
        .status()
        .context("run rdl bench fraud run")?;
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
    println!("--- fraud_throughput.csv\n{tp}");
    ensure!(tp.lines().count() == 2, "expected one throughput row");
    ensure!(out.join("resources.csv").is_file() && out.join("manifest.json").is_file());
    let has_microbatch_csv = std::fs::read_dir(&metrics_dir)?
        .filter_map(|e| e.ok())
        .any(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("spark_microbatches_")
        });
    ensure!(
        has_microbatch_csv,
        "expected spark_microbatches_*.csv output"
    );
    Ok(())
}

#[test]
#[ignore = "needs Docker and Spark image; run on rdl-dev2/rdl-dev3 inside /tmp/rdl-docker.lock"]
fn it_fraud_spark() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let _cleanup = Cleanup { repo: repo.clone() };
    let profile = std::env::var("RDL_IT_FRAUD_PROFILE").unwrap_or_else(|_| "rdl-dev2".into());
    let groups_raw =
        std::env::var("RDL_IT_FRAUD_SPARK_GROUPS").unwrap_or_else(|_| "j-tuned".into());
    let out = tempfile::tempdir()?;
    for group in groups_raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        run_group_workload(
            &repo,
            &out.path().join(format!("{group}_w1")),
            group,
            &profile,
            "w1",
            "500",
        )?;
        run_group_workload(
            &repo,
            &out.path().join(format!("{group}_w2")),
            group,
            &profile,
            "w2",
            "500",
        )?;
    }
    Ok(())
}
