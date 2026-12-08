use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::Path,
};

use serde::Serialize;

use crate::{BenchError, sampler::ResourceSample};

/// One row of `queries.csv`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct QueryRecord {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub round: u32,
    pub query: String,
    pub status: String,
    pub plan_ms: Option<f64>,
    pub exec_ms: Option<f64>,
    pub wall_ms: Option<f64>,
}

/// Non-trimmed summary statistics (median, min, max).
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Stats {
    pub median: f64,
    pub min: f64,
    pub max: f64,
}

impl Stats {
    /// Compute exact median, min, and max without dropping any data points.
    pub fn from_values(values: &[f64]) -> Option<Self> {
        let mut sorted: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
        if sorted.is_empty() {
            return None;
        }
        sorted.sort_by(f64::total_cmp);
        let len = sorted.len();
        let median = if len % 2 == 1 {
            sorted[len / 2]
        } else {
            (sorted[len / 2 - 1] + sorted[len / 2]) / 2.0
        };
        Some(Self {
            median,
            min: sorted[0],
            max: sorted[len - 1],
        })
    }
}

/// One row of `summary.csv` (one per `(stack, config, scale)`).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SummaryRow {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub run_status: String,
    pub cold_start_ms: Option<f64>,
    pub seed_ms: Option<f64>,
    /// Compressed download size of `linux/amd64` container images in bytes (OCI/Docker manifest
    /// config + layers, deduplicated by blob digest across images within each stack; includes
    /// `rdl_runtime` for R/M stacks and the 3 pinned Maven JARs baked into Stack J's HMS/Spark
    /// images).
    pub container_images_bytes: Option<u64>,
    /// Size of the `rdl` binary mounted into the DataFusion worker container (R/M stacks only).
    pub rdl_binary_bytes: Option<u64>,
    /// Combined runtime artifact download size: `container_images_bytes + rdl_binary_bytes` for
    /// R/M, `container_images_bytes` for J.
    pub image_total_bytes: Option<u64>,
    pub idle_mem_bytes_median: Option<f64>,
    pub idle_mem_bytes_min: Option<f64>,
    pub idle_mem_bytes_max: Option<f64>,
    pub peak_mem_bytes_median: Option<f64>,
    pub peak_mem_bytes_min: Option<f64>,
    pub peak_mem_bytes_max: Option<f64>,
    pub cpu_secs_total: Option<f64>,
    pub cpu_secs_median: Option<f64>,
    pub cpu_secs_min: Option<f64>,
    pub cpu_secs_max: Option<f64>,
    pub cold_query_total_ms: Option<f64>,
    pub warm_round_total_ms_median: Option<f64>,
    pub warm_round_total_ms_min: Option<f64>,
    pub warm_round_total_ms_max: Option<f64>,
    pub warm_query_ms_median: Option<f64>,
    pub warm_query_ms_min: Option<f64>,
    pub warm_query_ms_max: Option<f64>,
    pub match_count: usize,
    pub mismatch_count: usize,
    pub fail_count: usize,
}

/// Inputs required to compute one [`SummaryRow`] for a completed `(stack, config, scale)` run.
pub struct RunSummaryInput<'a> {
    pub stack: &'a str,
    pub config: &'a str,
    pub scale: &'a str,
    pub startup_failed: bool,
    pub cold_start_ms: Option<f64>,
    pub seed_ms: Option<f64>,
    pub container_images_bytes: Option<u64>,
    pub rdl_binary_bytes: Option<u64>,
    pub queries: &'a [QueryRecord],
    pub idle_samples: &'a [ResourceSample],
    pub round_samples: &'a [Vec<ResourceSample>],
}

/// Compute a [`SummaryRow`] without trimming any valid observations; MISMATCH and FAIL queries
/// are strictly excluded from latency aggregates.
pub fn compute_summary_row(input: &RunSummaryInput<'_>) -> SummaryRow {
    // 1. Idle memory: sum container memory at each timestamp, then take median/min/max.
    let idle_totals = summed_memory_per_timestamp(input.idle_samples);
    let idle_stats = Stats::from_values(&idle_totals);

    // 2. Peak memory and CPU seconds per query round (cold + warm rounds).
    let mut round_peaks = Vec::new();
    let mut round_cpu_secs = Vec::new();
    for samples in input.round_samples {
        let mem_series = summed_memory_per_timestamp(samples);
        if let Some(peak) = mem_series.into_iter().reduce(f64::max) {
            round_peaks.push(peak);
        }
        if let Some(cpu_secs) = phase_cpu_seconds(samples) {
            round_cpu_secs.push(cpu_secs);
        }
    }
    let peak_stats = Stats::from_values(&round_peaks);
    let cpu_stats = Stats::from_values(&round_cpu_secs);
    let cpu_secs_total = if round_cpu_secs.is_empty() {
        None
    } else {
        Some(round_cpu_secs.iter().sum())
    };

    // 3. Query metrics: only TPC-H queries (`q01`..`q22`); exclude `session_start` / `stack_start`.
    let mut match_count = 0usize;
    let mut mismatch_count = 0usize;
    let mut fail_count = 0usize;

    let mut cold_exec_sum = 0.0f64;
    let mut cold_matched = 0usize;
    let mut warm_query_execs = Vec::new();
    let mut warm_rounds_by_id: BTreeMap<u32, (usize, usize, f64)> = BTreeMap::new();

    for rec in input.queries {
        if !is_tpch_query_name(&rec.query) {
            continue;
        }
        match rec.status.as_str() {
            "MATCH" => {
                match_count += 1;
                if let Some(exec_ms) = rec.exec_ms {
                    if rec.round == 0 {
                        cold_exec_sum += exec_ms;
                        cold_matched += 1;
                    } else {
                        warm_query_execs.push(exec_ms);
                        let entry = warm_rounds_by_id.entry(rec.round).or_insert((0, 0, 0.0));
                        entry.0 += 1;
                        entry.1 += 1;
                        entry.2 += exec_ms;
                    }
                }
            }
            "MISMATCH" => {
                mismatch_count += 1;
                if rec.round > 0 {
                    let entry = warm_rounds_by_id.entry(rec.round).or_insert((0, 0, 0.0));
                    entry.0 += 1;
                }
            }
            _ => {
                fail_count += 1;
                if rec.round > 0 {
                    let entry = warm_rounds_by_id.entry(rec.round).or_insert((0, 0, 0.0));
                    entry.0 += 1;
                }
            }
        }
    }

    // Only include warm rounds where every executed query in that round was MATCH.
    let complete_warm_totals: Vec<f64> = warm_rounds_by_id
        .values()
        .filter(|&&(total, matched, _)| total > 0 && total == matched)
        .map(|&(_, _, sum)| sum)
        .collect();

    let warm_round_stats = Stats::from_values(&complete_warm_totals);
    let warm_query_stats = Stats::from_values(&warm_query_execs);

    let run_status = if input.startup_failed || fail_count > 0 {
        "FAIL"
    } else if mismatch_count > 0 {
        "MISMATCH"
    } else {
        "OK"
    };

    let image_total_bytes = input
        .container_images_bytes
        .map(|imgs| imgs.saturating_add(input.rdl_binary_bytes.unwrap_or(0)));

    SummaryRow {
        stack: input.stack.to_owned(),
        config: input.config.to_owned(),
        scale: input.scale.to_owned(),
        run_status: run_status.to_owned(),
        cold_start_ms: input.cold_start_ms,
        seed_ms: input.seed_ms,
        container_images_bytes: input.container_images_bytes,
        rdl_binary_bytes: input.rdl_binary_bytes,
        image_total_bytes,
        idle_mem_bytes_median: idle_stats.map(|s| s.median),
        idle_mem_bytes_min: idle_stats.map(|s| s.min),
        idle_mem_bytes_max: idle_stats.map(|s| s.max),
        peak_mem_bytes_median: peak_stats.map(|s| s.median),
        peak_mem_bytes_min: peak_stats.map(|s| s.min),
        peak_mem_bytes_max: peak_stats.map(|s| s.max),
        cpu_secs_total,
        cpu_secs_median: cpu_stats.map(|s| s.median),
        cpu_secs_min: cpu_stats.map(|s| s.min),
        cpu_secs_max: cpu_stats.map(|s| s.max),
        cold_query_total_ms: (cold_matched > 0).then_some(cold_exec_sum),
        warm_round_total_ms_median: warm_round_stats.map(|s| s.median),
        warm_round_total_ms_min: warm_round_stats.map(|s| s.min),
        warm_round_total_ms_max: warm_round_stats.map(|s| s.max),
        warm_query_ms_median: warm_query_stats.map(|s| s.median),
        warm_query_ms_min: warm_query_stats.map(|s| s.min),
        warm_query_ms_max: warm_query_stats.map(|s| s.max),
        match_count,
        mismatch_count,
        fail_count,
    }
}

fn is_tpch_query_name(name: &str) -> bool {
    // `q01`..`q22` (TPC-H) or `p01`..`p12` (bank); excludes `session_start` / `stack_start`.
    name.len() == 3
        && (name.starts_with('q') || name.starts_with('p'))
        && name[1..].bytes().all(|b| b.is_ascii_digit())
}

fn summed_memory_per_timestamp(samples: &[ResourceSample]) -> Vec<f64> {
    let mut by_ts: BTreeMap<&str, u64> = BTreeMap::new();
    for sample in samples {
        let entry = by_ts.entry(sample.ts.as_str()).or_insert(0);
        *entry = entry.saturating_add(sample.mem_bytes);
    }
    by_ts.into_values().map(|bytes| bytes as f64).collect()
}

fn phase_cpu_seconds(samples: &[ResourceSample]) -> Option<f64> {
    let mut bounds: HashMap<&str, (u64, u64)> = HashMap::new();
    for sample in samples {
        bounds
            .entry(sample.container.as_str())
            .and_modify(|(first, last)| {
                *first = (*first).min(sample.cpu_usec);
                *last = (*last).max(sample.cpu_usec);
            })
            .or_insert((sample.cpu_usec, sample.cpu_usec));
    }
    if bounds.is_empty() {
        return None;
    }
    let total_usec: u64 = bounds
        .values()
        .map(|&(first, last)| last.saturating_sub(first))
        .sum();
    Some(total_usec as f64 / 1_000_000.0)
}

/// Write `queries.csv` with the exact required columns:
/// `stack,config,scale,round,query,status,plan_ms,exec_ms,wall_ms`.
pub fn write_queries_csv(path: &Path, records: &[QueryRecord]) -> Result<(), BenchError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|source| BenchError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let mut wtr = csv::Writer::from_path(path).map_err(|e| BenchError::Csv(e.to_string()))?;
    wtr.write_record([
        "stack", "config", "scale", "round", "query", "status", "plan_ms", "exec_ms", "wall_ms",
    ])
    .map_err(|e| BenchError::Csv(e.to_string()))?;
    for rec in records {
        wtr.write_record([
            rec.stack.as_str(),
            rec.config.as_str(),
            rec.scale.as_str(),
            &rec.round.to_string(),
            rec.query.as_str(),
            rec.status.as_str(),
            &fmt_opt_f64(rec.plan_ms),
            &fmt_opt_f64(rec.exec_ms),
            &fmt_opt_f64(rec.wall_ms),
        ])
        .map_err(|e| BenchError::Csv(e.to_string()))?;
    }
    wtr.flush().map_err(|source| BenchError::Io {
        path: path.to_path_buf(),
        source,
    })
}

/// Write `resources.csv` with the exact required columns:
/// `stack,scale,phase,ts,container,mem_bytes,cpu_usec`.
pub fn write_resources_csv(path: &Path, samples: &[ResourceSample]) -> Result<(), BenchError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|source| BenchError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let mut wtr = csv::Writer::from_path(path).map_err(|e| BenchError::Csv(e.to_string()))?;
    wtr.write_record([
        "stack",
        "scale",
        "phase",
        "ts",
        "container",
        "mem_bytes",
        "cpu_usec",
    ])
    .map_err(|e| BenchError::Csv(e.to_string()))?;
    for sample in samples {
        wtr.write_record([
            sample.stack.as_str(),
            sample.scale.as_str(),
            sample.phase.as_str(),
            sample.ts.as_str(),
            sample.container.as_str(),
            &sample.mem_bytes.to_string(),
            &sample.cpu_usec.to_string(),
        ])
        .map_err(|e| BenchError::Csv(e.to_string()))?;
    }
    wtr.flush().map_err(|source| BenchError::Io {
        path: path.to_path_buf(),
        source,
    })
}

/// Write `summary.csv` with one row per `(stack, config, scale)`.
pub fn write_summary_csv(path: &Path, rows: &[SummaryRow]) -> Result<(), BenchError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|source| BenchError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let mut wtr = csv::Writer::from_path(path).map_err(|e| BenchError::Csv(e.to_string()))?;
    wtr.write_record([
        "stack",
        "config",
        "scale",
        "run_status",
        "cold_start_ms",
        "seed_ms",
        "container_images_bytes",
        "rdl_binary_bytes",
        "image_total_bytes",
        "idle_mem_bytes_median",
        "idle_mem_bytes_min",
        "idle_mem_bytes_max",
        "peak_mem_bytes_median",
        "peak_mem_bytes_min",
        "peak_mem_bytes_max",
        "cpu_secs_total",
        "cpu_secs_median",
        "cpu_secs_min",
        "cpu_secs_max",
        "cold_query_total_ms",
        "warm_round_total_ms_median",
        "warm_round_total_ms_min",
        "warm_round_total_ms_max",
        "warm_query_ms_median",
        "warm_query_ms_min",
        "warm_query_ms_max",
        "match_count",
        "mismatch_count",
        "fail_count",
    ])
    .map_err(|e| BenchError::Csv(e.to_string()))?;

    for row in rows {
        wtr.write_record([
            row.stack.as_str(),
            row.config.as_str(),
            row.scale.as_str(),
            row.run_status.as_str(),
            &fmt_opt_f64(row.cold_start_ms),
            &fmt_opt_f64(row.seed_ms),
            &fmt_opt_u64(row.container_images_bytes),
            &fmt_opt_u64(row.rdl_binary_bytes),
            &fmt_opt_u64(row.image_total_bytes),
            &fmt_opt_f64(row.idle_mem_bytes_median),
            &fmt_opt_f64(row.idle_mem_bytes_min),
            &fmt_opt_f64(row.idle_mem_bytes_max),
            &fmt_opt_f64(row.peak_mem_bytes_median),
            &fmt_opt_f64(row.peak_mem_bytes_min),
            &fmt_opt_f64(row.peak_mem_bytes_max),
            &fmt_opt_f64(row.cpu_secs_total),
            &fmt_opt_f64(row.cpu_secs_median),
            &fmt_opt_f64(row.cpu_secs_min),
            &fmt_opt_f64(row.cpu_secs_max),
            &fmt_opt_f64(row.cold_query_total_ms),
            &fmt_opt_f64(row.warm_round_total_ms_median),
            &fmt_opt_f64(row.warm_round_total_ms_min),
            &fmt_opt_f64(row.warm_round_total_ms_max),
            &fmt_opt_f64(row.warm_query_ms_median),
            &fmt_opt_f64(row.warm_query_ms_min),
            &fmt_opt_f64(row.warm_query_ms_max),
            &row.match_count.to_string(),
            &row.mismatch_count.to_string(),
            &row.fail_count.to_string(),
        ])
        .map_err(|e| BenchError::Csv(e.to_string()))?;
    }
    wtr.flush().map_err(|source| BenchError::Io {
        path: path.to_path_buf(),
        source,
    })
}

/// Format a human-readable Markdown summary table for terminal output.
pub fn format_summary_table(rows: &[SummaryRow]) -> String {
    let mut out = String::new();
    out.push_str(
        "| Stack | Config | SF | Status | Cold Start (s) | Seed (s) | Idle Mem (MiB) | Peak Mem (MiB) | CPU (s) | Warm Round Median (s) | Compressed Images (MiB) | rdl Bin (MiB) | Total Artifact (MiB) | MATCH/MISMATCH/FAIL |\n",
    );
    out.push_str(
        "| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n",
    );
    for row in rows {
        let cold_start = fmt_opt_secs(row.cold_start_ms);
        let seed = fmt_opt_secs(row.seed_ms);
        let idle_mib = fmt_opt_mib(row.idle_mem_bytes_median);
        let peak_mib = fmt_opt_mib(row.peak_mem_bytes_max);
        let cpu = row
            .cpu_secs_total
            .map_or_else(|| "-".to_owned(), |v| format!("{v:.2}"));
        let warm_med = fmt_opt_secs(row.warm_round_total_ms_median);
        let images_mib = fmt_opt_u64_mib(row.container_images_bytes);
        let bin_mib = fmt_opt_u64_mib(row.rdl_binary_bytes);
        let total_mib = fmt_opt_u64_mib(row.image_total_bytes);
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {}/{}/{} |\n",
            row.stack,
            row.config,
            row.scale,
            row.run_status,
            cold_start,
            seed,
            idle_mib,
            peak_mib,
            cpu,
            warm_med,
            images_mib,
            bin_mib,
            total_mib,
            row.match_count,
            row.mismatch_count,
            row.fail_count,
        ));
    }
    out
}

fn fmt_opt_u64(value: Option<u64>) -> String {
    value.map_or_else(String::new, |v| v.to_string())
}

fn fmt_opt_u64_mib(value: Option<u64>) -> String {
    value.map_or_else(
        || "-".to_owned(),
        |b| format!("{:.1}", b as f64 / 1_048_576.0),
    )
}

fn fmt_opt_f64(value: Option<f64>) -> String {
    value.map_or_else(String::new, |v| format!("{v:.3}"))
}

fn fmt_opt_secs(ms: Option<f64>) -> String {
    ms.map_or_else(|| "-".to_owned(), |v| format!("{:.2}", v / 1_000.0))
}

fn fmt_opt_mib(bytes: Option<f64>) -> String {
    bytes.map_or_else(|| "-".to_owned(), |v| format!("{:.1}", v / 1_048_576.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(ts: &str, container: &str, mem: u64, cpu_usec: u64) -> ResourceSample {
        ResourceSample {
            stack: "r".into(),
            scale: "1".into(),
            phase: "warm".into(),
            ts: ts.into(),
            container: container.into(),
            mem_bytes: mem,
            cpu_usec,
        }
    }

    fn qrec(round: u32, query: &str, status: &str, exec_ms: Option<f64>) -> QueryRecord {
        QueryRecord {
            stack: "r".into(),
            config: "default".into(),
            scale: "1".into(),
            round,
            query: query.into(),
            status: status.into(),
            plan_ms: Some(10.0),
            exec_ms,
            wall_ms: exec_ms.map(|v| v + 10.0),
        }
    }

    #[test]
    fn stats_computes_exact_odd_and_even_medians_without_trimming() {
        let odd = Stats::from_values(&[100.0, 1.0, 5.0]).expect("non-empty");
        assert_eq!(odd.min, 1.0);
        assert_eq!(odd.median, 5.0);
        assert_eq!(odd.max, 100.0);

        let even = Stats::from_values(&[10.0, 2.0, 8.0, 4.0]).expect("non-empty");
        assert_eq!(even.min, 2.0);
        assert_eq!(even.median, 6.0);
        assert_eq!(even.max, 10.0);

        assert!(Stats::from_values(&[]).is_none());
    }

    #[test]
    fn summary_excludes_mismatch_and_fail_and_aggregates_resources_and_binary_size() {
        let queries = vec![
            qrec(0, "session_start", "OK", Some(5000.0)),
            qrec(0, "q01", "MATCH", Some(100.0)),
            qrec(0, "q02", "MATCH", Some(200.0)),
            qrec(1, "q01", "MATCH", Some(40.0)),
            qrec(1, "q02", "MATCH", Some(50.0)),
            qrec(2, "q01", "MATCH", Some(60.0)),
            qrec(2, "q02", "MATCH", Some(50.0)),
            qrec(3, "q01", "MISMATCH", Some(9999.0)),
            qrec(3, "q02", "FAIL", None),
        ];

        let idle_samples = vec![
            sample("t1", "rustfs", 100, 1_000),
            sample("t1", "postgres", 50, 500),
            sample("t2", "rustfs", 120, 1_100),
            sample("t2", "postgres", 60, 550),
            sample("t3", "rustfs", 110, 1_200),
            sample("t3", "postgres", 55, 600),
        ];

        let round0_samples = vec![
            sample("r0t1", "rustfs", 200, 2_000_000),
            sample("r0t2", "rustfs", 300, 4_000_000),
        ];
        let round1_samples = vec![
            sample("r1t1", "rustfs", 250, 4_000_000),
            sample("r1t2", "rustfs", 400, 7_000_000),
        ];
        let round_samples = vec![round0_samples, round1_samples];

        let row = compute_summary_row(&RunSummaryInput {
            stack: "r",
            config: "default",
            scale: "1",
            startup_failed: false,
            cold_start_ms: Some(12_345.0),
            seed_ms: Some(8_000.0),
            container_images_bytes: Some(500_000_000),
            rdl_binary_bytes: Some(50_000_000),
            queries: &queries,
            idle_samples: &idle_samples,
            round_samples: &round_samples,
        });

        assert_eq!(row.run_status, "FAIL");
        assert_eq!(row.container_images_bytes, Some(500_000_000));
        assert_eq!(row.rdl_binary_bytes, Some(50_000_000));
        assert_eq!(row.image_total_bytes, Some(550_000_000));
        assert_eq!(row.match_count, 6);
        assert_eq!(row.mismatch_count, 1);
        assert_eq!(row.fail_count, 1);
        assert_eq!(row.cold_query_total_ms, Some(300.0));
        assert_eq!(row.warm_query_ms_min, Some(40.0));
        assert_eq!(row.warm_query_ms_median, Some(50.0));
        assert_eq!(row.warm_query_ms_max, Some(60.0));
        assert_eq!(row.warm_round_total_ms_min, Some(90.0));
        assert_eq!(row.warm_round_total_ms_median, Some(100.0));
        assert_eq!(row.warm_round_total_ms_max, Some(110.0));
        assert_eq!(row.idle_mem_bytes_min, Some(150.0));
        assert_eq!(row.idle_mem_bytes_median, Some(165.0));
        assert_eq!(row.idle_mem_bytes_max, Some(180.0));
        assert_eq!(row.peak_mem_bytes_min, Some(300.0));
        assert_eq!(row.peak_mem_bytes_median, Some(350.0));
        assert_eq!(row.peak_mem_bytes_max, Some(400.0));
        assert_eq!(row.cpu_secs_total, Some(5.0));
        assert_eq!(row.cpu_secs_min, Some(2.0));
        assert_eq!(row.cpu_secs_median, Some(2.5));
        assert_eq!(row.cpu_secs_max, Some(3.0));
    }
}
