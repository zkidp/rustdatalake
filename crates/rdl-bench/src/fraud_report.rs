//! Recognise fraud benchmark result directories (T33/T37) in `rdl bench report`,
//! consolidate single-run or multi-group suite CSVs, compute per-1k-TPS resource summaries
//! and max sustainable throughput, and render all T37 SVG charts + Markdown report.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
};

use plotters::{
    prelude::*,
    style::{FontDesc, FontFamily, FontStyle},
};
use serde::{Deserialize, Serialize};

use crate::{BenchError, report::GeneratedReport, report::ReportOptions};

const MIB: f64 = 1024.0 * 1024.0;

// T37 sustainability thresholds (docs/tasks/T37-fraud-formal.md).
const W1_LATENCY_P99_LIMIT_MS: f64 = 100.0;
const W1_FRESHNESS_P99_LIMIT_MS: f64 = 2_000.0;
const W2_ALERT_P99_LIMIT_MS: f64 = 10_000.0;
const MIN_ACHIEVED_RATE_RATIO: f64 = 0.99;
const MAX_SETTLE_SECS: f64 = 30.0;

/// Canonical ordering of the 9 T37 comparison groups.
const GROUP_ORDER: [&str; 9] = [
    "r-redis",
    "r-direct-tuned",
    "r-direct-default",
    "f-tuned",
    "f-default",
    "f-tuned-kafka",
    "j-tuned",
    "j-default",
    "j-tuned-kafka",
];

/// Tables written by `rdl bench fraud run`, in report order.
pub const FRAUD_TABLES: [(&str, &str); 7] = [
    ("fraud_throughput.csv", "Throughput and checks"),
    ("fraud_latency.csv", "Decision latency (W1)"),
    ("fraud_freshness.csv", "Feature freshness (W1)"),
    ("fraud_detection.csv", "Detection"),
    ("fraud_alerts.csv", "Alert latency (W2)"),
    ("fraud_check.csv", "Consistency check"),
    ("resources.csv", "Resources (raw samples; see file)"),
];

/// A directory is a fraud result when its `manifest.json` has `"kind": "fraud"` or `"fraud-suite"`,
/// or when it contains `suite_progress.json` or `fraud_throughput.csv`.
pub fn is_fraud_results(dir: &Path) -> bool {
    let manifest_ok = fs::read_to_string(dir.join("manifest.json"))
        .ok()
        .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
        .is_some_and(|v| {
            matches!(
                v.get("kind").and_then(|k| k.as_str()),
                Some("fraud" | "fraud-suite")
            )
        });
    manifest_ok
        || dir.join("suite_progress.json").is_file()
        || dir.join("fraud_throughput.csv").is_file()
}

fn group_rank(group: &str) -> (usize, &str) {
    let idx = GROUP_ORDER
        .iter()
        .position(|&g| g == group)
        .unwrap_or(GROUP_ORDER.len());
    (idx, group)
}

fn group_color(group: &str) -> RGBColor {
    match group {
        "r-redis" => RGBColor(37, 99, 235),           // Vivid Blue
        "r-direct-tuned" => RGBColor(8, 145, 178),    // Cyan
        "r-direct-default" => RGBColor(99, 102, 241), // Indigo
        "f-tuned" => RGBColor(16, 185, 129),          // Emerald
        "f-default" => RGBColor(101, 163, 13),        // Lime
        "f-tuned-kafka" => RGBColor(15, 118, 110),    // Dark Teal
        "j-tuned" => RGBColor(217, 119, 6),           // Amber
        "j-default" => RGBColor(220, 38, 38),         // Red
        "j-tuned-kafka" => RGBColor(154, 52, 18),     // Rust/Orange
        _ => RGBColor(107, 114, 128),                 // Gray
    }
}

fn font_sans(size: i32) -> FontDesc<'static> {
    FontDesc::new(FontFamily::SansSerif, f64::from(size), FontStyle::Normal)
}

fn font_sans_bold(size: i32) -> FontDesc<'static> {
    FontDesc::new(FontFamily::SansSerif, f64::from(size), FontStyle::Bold)
}

fn map_plot_err<E: std::fmt::Display>(e: E) -> BenchError {
    BenchError::Report(format!("chart render error: {e}"))
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct ThroughputCsvRow {
    group: String,
    workload: String,
    source: String,
    rate: u32,
    measure_secs: f64,
    sent: u64,
    completed: u64,
    errors: u64,
    achieved_rate: f64,
    ref_late: u64,
    engine_late: Option<i64>,
    settle_secs: f64,
    check: String,
    offline_decisions: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct LatencyCsvRow {
    group: String,
    workload: String,
    source: String,
    rate: u32,
    stage: String,
    count: u64,
    errors: u64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    p999_ms: f64,
    max_ms: f64,
    mean_ms: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct FreshnessCsvRow {
    group: String,
    source: String,
    rate: u32,
    probes: u64,
    timeouts: u64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct DetectionCsvRow {
    group: String,
    source: String,
    rate: u32,
    fraud_type: String,
    txns: u64,
    flagged: u64,
    recall: f64,
    missed_should_flag: u64,
    mean_seen_ratio: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct AlertCsvRow {
    group: String,
    source: String,
    rate: u32,
    rule: String,
    alerts: u64,
    unmatched: u64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct CheckCsvRow {
    group: String,
    workload: String,
    source: String,
    rate: u32,
    table: String,
    expected_rows: u64,
    actual_rows: u64,
    mismatches: u64,
    status: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct ResourceCsvRow {
    stack: String,
    scale: String,
    phase: String,
    ts: String,
    container: String,
    mem_bytes: u64,
    cpu_usec: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct ColdIdleCsvRow {
    group: String,
    workload: String,
    compose_up_ms: u64,
    setup_ms: u64,
    cold_start_ms: u64,
    idle_secs: u64,
    engine_idle_mib_median: f64,
    lakehouse_idle_mib_median: f64,
    infra_idle_mib_median: f64,
    total_idle_mib_median: f64,
    total_idle_mib_peak: f64,
    sampler: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FraudResourceSummaryRow {
    pub group: String,
    pub workload: String,
    pub source: String,
    pub rate: u32,
    pub achieved_rate: f64,
    pub measure_secs: f64,
    pub engine_cpu_cores: f64,
    pub lakehouse_cpu_cores: f64,
    pub infra_cpu_cores: f64,
    pub stack_cpu_cores: f64,
    pub engine_mem_med_mib: f64,
    pub engine_mem_peak_mib: f64,
    pub lakehouse_mem_peak_mib: f64,
    pub infra_mem_peak_mib: f64,
    pub stack_mem_med_mib: f64,
    pub stack_mem_peak_mib: f64,
    pub engine_cpu_per_1k_tps: f64,
    pub stack_cpu_per_1k_tps: f64,
    pub engine_mem_per_1k_tps_mib: f64,
    pub stack_mem_per_1k_tps_mib: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FraudSustainableRow {
    pub group: String,
    pub workload: String,
    pub source: String,
    pub max_sustainable_rate: u32,
    pub highest_tested_rate: u32,
    pub limiting_reason: String,
}

#[derive(Clone, Debug)]
struct ManifestTierRow {
    group: String,
    workload: String,
    source: String,
    rate: u32,
    check: String,
    error: Option<String>,
    unsustainable_reasons: Vec<String>,
}

#[derive(Default)]
struct FraudDataset {
    manifests: Vec<serde_json::Value>,
    manifest_tiers: Vec<ManifestTierRow>,
    throughput: Vec<ThroughputCsvRow>,
    latency: Vec<LatencyCsvRow>,
    freshness: Vec<FreshnessCsvRow>,
    detection: Vec<DetectionCsvRow>,
    alerts: Vec<AlertCsvRow>,
    check: Vec<CheckCsvRow>,
    resources: Vec<FraudResourceSummaryRow>,
    cold_idle: Vec<ColdIdleCsvRow>,
}

fn extract_manifest_tiers(v: &serde_json::Value) -> Vec<ManifestTierRow> {
    let Some(group) = v.pointer("/group/name").and_then(serde_json::Value::as_str) else {
        return Vec::new();
    };
    let Some(workload) = v.get("workload").and_then(serde_json::Value::as_str) else {
        return Vec::new();
    };
    let Some(source) = v.get("source").and_then(serde_json::Value::as_str) else {
        return Vec::new();
    };
    let Some(tiers) = v.get("tiers").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    tiers
        .iter()
        .filter_map(|t| {
            let rate = t
                .get("rate")
                .and_then(serde_json::Value::as_u64)
                .and_then(|r| u32::try_from(r).ok())?;
            let check = t
                .get("check")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .to_owned();
            let error = t
                .get("error")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            let unsustainable_reasons = t
                .get("unsustainable_reasons")
                .and_then(serde_json::Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            Some(ManifestTierRow {
                group: group.to_owned(),
                workload: workload.to_owned(),
                source: source.to_owned(),
                rate,
                check,
                error,
                unsustainable_reasons,
            })
        })
        .collect()
}

fn read_csv_vec<T: for<'de> Deserialize<'de>>(path: &Path) -> Vec<T> {
    if !path.is_file() {
        return Vec::new();
    }
    csv::Reader::from_path(path)
        .map(|mut r| r.deserialize().filter_map(Result::ok).collect())
        .unwrap_or_default()
}

fn write_csv_vec<T: Serialize>(path: &Path, rows: &[T]) -> Result<(), BenchError> {
    let mut w = csv::Writer::from_path(path).map_err(|e| BenchError::Csv(e.to_string()))?;
    for r in rows {
        w.serialize(r).map_err(|e| BenchError::Csv(e.to_string()))?;
    }
    w.flush().map_err(|source| BenchError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn discover_run_dirs(root: &Path, out: &mut Vec<PathBuf>) {
    let manifest = root.join("manifest.json");
    if manifest.is_file()
        && fs::read_to_string(&manifest)
            .ok()
            .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
            .is_some_and(|v| v.get("kind").and_then(|k| k.as_str()) == Some("fraud"))
    {
        out.push(root.to_path_buf());
        return;
    }
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    let mut subdirs: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    subdirs.sort();
    for d in subdirs {
        discover_run_dirs(&d, out);
    }
}

fn classify_container(container: &str) -> &'static str {
    let c = container.to_ascii_lowercase();
    if c.starts_with("proc:") {
        "proc"
    } else if c.contains("redpanda") || c.contains("kafka") || c.contains("redis") {
        "infra"
    } else if c.contains("risingwave")
        || c.contains("spark")
        || c.contains("jobmanager")
        || c.contains("taskmanager")
    {
        "engine"
    } else {
        "lakehouse"
    }
}

fn median_f64(mut v: Vec<f64>) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

fn summarize_tier_resources(
    tp: &ThroughputCsvRow,
    samples: &[ResourceCsvRow],
) -> Option<FraudResourceSummaryRow> {
    let measure: Vec<&ResourceCsvRow> = samples
        .iter()
        .filter(|s| s.phase == "measure" && classify_container(&s.container) != "proc")
        .collect();
    if measure.is_empty() {
        return None;
    }

    // Per-container CPU delta across the measure phase.
    let mut cpu_bounds: BTreeMap<(&str, &str), (u64, u64)> = BTreeMap::new();
    let mut mem_by_sec: BTreeMap<(&str, &str), f64> = BTreeMap::new();
    let mut stack_mem_by_sec: BTreeMap<&str, f64> = BTreeMap::new();
    for s in &measure {
        let bucket = classify_container(&s.container);
        let e = cpu_bounds
            .entry((bucket, s.container.as_str()))
            .or_insert((s.cpu_usec, s.cpu_usec));
        e.0 = e.0.min(s.cpu_usec);
        e.1 = e.1.max(s.cpu_usec);

        let sec = if s.ts.len() >= 19 {
            &s.ts[..19]
        } else {
            s.ts.as_str()
        };
        let mib = s.mem_bytes as f64 / MIB;
        *mem_by_sec.entry((bucket, sec)).or_insert(0.0) += mib;
        *stack_mem_by_sec.entry(sec).or_insert(0.0) += mib;
    }

    let dur = if tp.measure_secs > 0.0 {
        tp.measure_secs
    } else {
        stack_mem_by_sec.len().max(1) as f64
    };
    let cpu_cores = |bucket: &str| -> f64 {
        let usec: u64 = cpu_bounds
            .iter()
            .filter(|((b, _), _)| *b == bucket)
            .map(|(_, (lo, hi))| hi.saturating_sub(*lo))
            .sum();
        (usec as f64 / 1_000_000.0) / dur
    };
    let mem_stats = |bucket: &str| -> (f64, f64) {
        let vals: Vec<f64> = mem_by_sec
            .iter()
            .filter(|((b, _), _)| *b == bucket)
            .map(|(_, v)| *v)
            .collect();
        let peak = vals.iter().copied().fold(0.0f64, f64::max);
        (median_f64(vals), peak)
    };

    let engine_cpu = cpu_cores("engine");
    let lakehouse_cpu = cpu_cores("lakehouse");
    let infra_cpu = cpu_cores("infra");
    let stack_cpu = engine_cpu + lakehouse_cpu + infra_cpu;

    let (engine_med, engine_peak) = mem_stats("engine");
    let (_, lakehouse_peak) = mem_stats("lakehouse");
    let (_, infra_peak) = mem_stats("infra");
    let stack_vals: Vec<f64> = stack_mem_by_sec.values().copied().collect();
    let stack_peak = stack_vals.iter().copied().fold(0.0f64, f64::max);
    let stack_med = median_f64(stack_vals);

    let k_tps = (tp.achieved_rate / 1000.0).max(1e-9);
    Some(FraudResourceSummaryRow {
        group: tp.group.clone(),
        workload: tp.workload.clone(),
        source: tp.source.clone(),
        rate: tp.rate,
        achieved_rate: tp.achieved_rate,
        measure_secs: dur,
        engine_cpu_cores: engine_cpu,
        lakehouse_cpu_cores: lakehouse_cpu,
        infra_cpu_cores: infra_cpu,
        stack_cpu_cores: stack_cpu,
        engine_mem_med_mib: engine_med,
        engine_mem_peak_mib: engine_peak,
        lakehouse_mem_peak_mib: lakehouse_peak,
        infra_mem_peak_mib: infra_peak,
        stack_mem_med_mib: stack_med,
        stack_mem_peak_mib: stack_peak,
        engine_cpu_per_1k_tps: engine_cpu / k_tps,
        stack_cpu_per_1k_tps: stack_cpu / k_tps,
        engine_mem_per_1k_tps_mib: engine_peak / k_tps,
        stack_mem_per_1k_tps_mib: stack_peak / k_tps,
    })
}

fn load_dataset(root: &Path) -> FraudDataset {
    let mut ds = FraudDataset::default();
    let mut run_dirs = Vec::new();
    discover_run_dirs(root, &mut run_dirs);

    if run_dirs.is_empty() {
        // Consolidated summary directory (pre-merged CSVs).
        ds.throughput = read_csv_vec(&root.join("fraud_throughput.csv"));
        ds.latency = read_csv_vec(&root.join("fraud_latency.csv"));
        ds.freshness = read_csv_vec(&root.join("fraud_freshness.csv"));
        ds.detection = read_csv_vec(&root.join("fraud_detection.csv"));
        ds.alerts = read_csv_vec(&root.join("fraud_alerts.csv"));
        ds.check = read_csv_vec(&root.join("fraud_check.csv"));
        ds.resources = read_csv_vec(&root.join("fraud_resources_summary.csv"));
        ds.cold_idle = read_csv_vec(&root.join("fraud_cold_idle.csv"));
        if let Ok(t) = fs::read_to_string(root.join("manifest.json"))
            && let Ok(v) = serde_json::from_str::<serde_json::Value>(&t)
        {
            ds.manifest_tiers.extend(extract_manifest_tiers(&v));
            ds.manifests.push(v);
        }
    } else {
        for dir in &run_dirs {
            if let Ok(t) = fs::read_to_string(dir.join("manifest.json"))
                && let Ok(v) = serde_json::from_str::<serde_json::Value>(&t)
            {
                ds.manifest_tiers.extend(extract_manifest_tiers(&v));
                ds.manifests.push(v);
            }
            let tps: Vec<ThroughputCsvRow> = read_csv_vec(&dir.join("fraud_throughput.csv"));
            let all_res: Vec<ResourceCsvRow> = read_csv_vec(&dir.join("resources.csv"));
            for tp in &tps {
                let tier_res_path = dir
                    .join(format!(
                        "{}_{}_{}_{}",
                        tp.group, tp.workload, tp.source, tp.rate
                    ))
                    .join("resources.csv");
                let samples = if tier_res_path.is_file() {
                    read_csv_vec(&tier_res_path)
                } else {
                    let rate_s = tp.rate.to_string();
                    all_res
                        .iter()
                        .filter(|r| r.stack == tp.group && r.scale == rate_s)
                        .cloned()
                        .collect()
                };
                if let Some(rs) = summarize_tier_resources(tp, &samples) {
                    ds.resources.push(rs);
                }
            }
            ds.throughput.extend(tps);
            ds.latency
                .extend(read_csv_vec(&dir.join("fraud_latency.csv")));
            ds.freshness
                .extend(read_csv_vec(&dir.join("fraud_freshness.csv")));
            ds.detection
                .extend(read_csv_vec(&dir.join("fraud_detection.csv")));
            ds.alerts
                .extend(read_csv_vec(&dir.join("fraud_alerts.csv")));
            ds.check.extend(read_csv_vec(&dir.join("fraud_check.csv")));
        }
        ds.cold_idle = read_csv_vec(&root.join("fraud_cold_idle.csv"));
        if ds.cold_idle.is_empty() {
            ds.cold_idle = read_csv_vec(&root.join("cold_idle").join("fraud_cold_idle.csv"));
        }
    }

    // Sort deterministically by canonical group order, workload, source, rate.
    ds.throughput.sort_by(|a, b| {
        (group_rank(&a.group), &a.workload, &a.source, a.rate).cmp(&(
            group_rank(&b.group),
            &b.workload,
            &b.source,
            b.rate,
        ))
    });
    ds.latency.sort_by(|a, b| {
        (
            group_rank(&a.group),
            &a.workload,
            &a.source,
            a.rate,
            &a.stage,
        )
            .cmp(&(
                group_rank(&b.group),
                &b.workload,
                &b.source,
                b.rate,
                &b.stage,
            ))
    });
    ds.freshness.sort_by(|a, b| {
        (group_rank(&a.group), &a.source, a.rate).cmp(&(group_rank(&b.group), &b.source, b.rate))
    });
    ds.detection.sort_by(|a, b| {
        (group_rank(&a.group), &a.source, a.rate, &a.fraud_type).cmp(&(
            group_rank(&b.group),
            &b.source,
            b.rate,
            &b.fraud_type,
        ))
    });
    ds.alerts.sort_by(|a, b| {
        (group_rank(&a.group), &a.source, a.rate, &a.rule).cmp(&(
            group_rank(&b.group),
            &b.source,
            b.rate,
            &b.rule,
        ))
    });
    ds.resources.sort_by(|a, b| {
        (group_rank(&a.group), &a.workload, &a.source, a.rate).cmp(&(
            group_rank(&b.group),
            &b.workload,
            &b.source,
            b.rate,
        ))
    });
    ds.manifest_tiers.sort_by(|a, b| {
        (group_rank(&a.group), &a.workload, &a.source, a.rate).cmp(&(
            group_rank(&b.group),
            &b.workload,
            &b.source,
            b.rate,
        ))
    });
    ds
}

fn evaluate_tier_sustainable(tp: &ThroughputCsvRow, ds: &FraudDataset) -> (bool, Vec<String>) {
    let mut reasons = Vec::new();
    let min_rate = f64::from(tp.rate) * MIN_ACHIEVED_RATE_RATIO;
    if tp.achieved_rate < min_rate {
        reasons.push(format!("rate {:.1}<{:.1}", tp.achieved_rate, min_rate));
    }
    if tp.settle_secs > MAX_SETTLE_SECS {
        reasons.push(format!("settle {:.1}s>30s", tp.settle_secs));
    }
    if tp.workload == "w1" {
        match ds.latency.iter().find(|r| {
            r.group == tp.group
                && r.workload == "w1"
                && r.source == tp.source
                && r.rate == tp.rate
                && r.stage == "client"
        }) {
            Some(c) if c.count > 0 => {
                if c.p99_ms > W1_LATENCY_P99_LIMIT_MS {
                    reasons.push(format!("lat p99 {:.1}ms>100ms", c.p99_ms));
                }
            }
            _ => reasons.push("no client latency".into()),
        }
        match ds
            .freshness
            .iter()
            .find(|f| f.group == tp.group && f.source == tp.source && f.rate == tp.rate)
        {
            Some(f) if f.probes > 0 => {
                if f.p99_ms > W1_FRESHNESS_P99_LIMIT_MS {
                    reasons.push(format!("fresh p99 {:.0}ms>2000ms", f.p99_ms));
                }
            }
            _ => reasons.push("no freshness probes".into()),
        }
    } else if tp.workload == "w2" {
        let mut total_alerts = 0u64;
        for a in ds
            .alerts
            .iter()
            .filter(|a| a.group == tp.group && a.source == tp.source && a.rate == tp.rate)
        {
            total_alerts += a.alerts;
            if a.alerts > 0 && a.p99_ms > W2_ALERT_P99_LIMIT_MS {
                reasons.push(format!("{} p99 {:.0}ms>10000ms", a.rule, a.p99_ms));
            }
        }
        if total_alerts == 0 && tp.measure_secs >= 60.0 {
            reasons.push("0 alerts in window".into());
        }
    }
    (reasons.is_empty(), reasons)
}

fn compute_max_sustainable(ds: &FraudDataset, source: &str) -> Vec<FraudSustainableRow> {
    let mut keys: BTreeSet<(String, String)> = BTreeSet::new();
    for tp in &ds.throughput {
        if tp.source == source {
            keys.insert((tp.group.clone(), tp.workload.clone()));
        }
    }
    for mt in &ds.manifest_tiers {
        if mt.source == source {
            keys.insert((mt.group.clone(), mt.workload.clone()));
        }
    }
    let mut ordered: Vec<(String, String)> = keys.into_iter().collect();
    ordered.sort_by(|a, b| (a.1.as_str(), group_rank(&a.0)).cmp(&(b.1.as_str(), group_rank(&b.0))));

    let mut out = Vec::new();
    for (group, workload) in ordered {
        let mut rates: BTreeSet<u32> = BTreeSet::new();
        for tp in ds
            .throughput
            .iter()
            .filter(|t| t.group == group && t.workload == workload && t.source == source)
        {
            rates.insert(tp.rate);
        }
        for mt in ds
            .manifest_tiers
            .iter()
            .filter(|m| m.group == group && m.workload == workload && m.source == source)
        {
            rates.insert(mt.rate);
        }

        let mut max_ok = 0u32;
        let mut highest = 0u32;
        let mut limiting = String::from("passed all tested tiers");
        for rate in rates {
            highest = highest.max(rate);
            if let Some(tp) = ds.throughput.iter().find(|t| {
                t.group == group && t.workload == workload && t.source == source && t.rate == rate
            }) {
                let (ok, mut reasons) = evaluate_tier_sustainable(tp, ds);
                let check_ok = tp.check == "MATCH";
                if !check_ok {
                    reasons.push(format!("check={}", tp.check));
                }
                let offline_ok = tp.workload != "w1" || tp.offline_decisions.starts_with("MATCH");
                if !offline_ok {
                    let label = if tp.offline_decisions.is_empty() {
                        "missing"
                    } else {
                        tp.offline_decisions.as_str()
                    };
                    reasons.push(format!("offline={label}"));
                }
                if ok && check_ok && offline_ok {
                    max_ok = max_ok.max(tp.rate);
                } else if limiting == "passed all tested tiers" {
                    limiting = format!("@{}: {}", tp.rate, reasons.join(", "));
                }
            } else if let Some(mt) = ds.manifest_tiers.iter().find(|m| {
                m.group == group && m.workload == workload && m.source == source && m.rate == rate
            }) && limiting == "passed all tested tiers"
            {
                if let Some(err) = mt.error.as_deref().filter(|s| !s.is_empty()) {
                    limiting = format!("@{rate}: check={} ({err})", mt.check);
                } else if !mt.unsustainable_reasons.is_empty() {
                    limiting = format!("@{rate}: {}", mt.unsustainable_reasons.join(", "));
                } else {
                    limiting = format!("@{rate}: check={}", mt.check);
                }
            }
        }
        out.push(FraudSustainableRow {
            group,
            workload,
            source: source.into(),
            max_sustainable_rate: max_ok,
            highest_tested_rate: highest,
            limiting_reason: limiting,
        });
    }
    out
}

fn ordered_groups<'a>(iter: impl Iterator<Item = &'a str>) -> Vec<String> {
    let set: BTreeSet<String> = iter.map(str::to_owned).collect();
    let mut v: Vec<String> = set.into_iter().collect();
    v.sort_by(|a, b| group_rank(a).cmp(&group_rank(b)));
    v
}

fn nice_linear_ceiling(v: f64) -> f64 {
    if !v.is_finite() || v <= 0.0 {
        return 1.0;
    }
    let exp = v.log10().floor();
    let mag = 10f64.powf(exp);
    let norm = v / mag;
    let step = if norm <= 1.0 {
        1.0
    } else if norm <= 1.2 {
        1.2
    } else if norm <= 1.5 {
        1.5
    } else if norm <= 2.0 {
        2.0
    } else if norm <= 2.5 {
        2.5
    } else if norm <= 3.0 {
        3.0
    } else if norm <= 4.0 {
        4.0
    } else if norm <= 5.0 {
        5.0
    } else if norm <= 6.0 {
        6.0
    } else if norm <= 8.0 {
        8.0
    } else {
        10.0
    };
    step * mag
}

// ---------- Chart 1: W1 Decision Latency (p50 / p95 / p99 / p99.9 by rate tier) ----------

fn render_w1_latency_chart(path: &Path, ds: &FraudDataset) -> Result<bool, BenchError> {
    let rows: Vec<&LatencyCsvRow> = ds
        .latency
        .iter()
        .filter(|r| {
            r.workload == "w1" && r.source == "synthetic" && r.stage == "client" && r.count > 0
        })
        .collect();
    if rows.is_empty() {
        return Ok(false);
    }
    let rates: Vec<u32> = rows
        .iter()
        .map(|r| r.rate)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let groups = ordered_groups(rows.iter().map(|r| r.group.as_str()));

    let mut max_ms = 120.0f64;
    let mut min_ms = 1.0f64;
    for r in &rows {
        max_ms = max_ms.max(r.p999_ms);
        if r.p50_ms > 0.0 {
            min_ms = min_ms.min(r.p50_ms);
        }
    }
    let y_min = (min_ms * 0.5).clamp(0.1, 1.0);
    let y_max = 10f64.powf((max_ms * 1.4).log10().ceil());

    let width = (1100u32).max(rates.len() as u32 * 260 + 220);
    let height = 560u32;
    let root = SVGBackend::new(path, (width, height)).into_drawing_area();
    root.fill(&WHITE).map_err(map_plot_err)?;

    let mut chart = ChartBuilder::on(&root)
        .caption(
            "W1 Decision Latency Distribution by Group & Rate (Box = p50–p99, Whisker = p95/p99.9, Log Scale)",
            font_sans_bold(18).color(&BLACK),
        )
        .margin(20)
        .margin_top(24)
        .margin_bottom(24)
        .x_label_area_size(48)
        .y_label_area_size(76)
        .build_cartesian_2d(0.0..(rates.len() as f64), (y_min..y_max).log_scale())
        .map_err(map_plot_err)?;

    chart
        .configure_mesh()
        .disable_x_mesh()
        .y_desc("Decision Latency (ms, log)")
        .x_desc("Target Rate (TPS)")
        .x_labels(rates.len() * 2 + 1)
        .x_label_formatter(&|x| {
            let frac = x - x.floor();
            if (frac - 0.5).abs() < 0.05 {
                rates
                    .get(x.floor() as usize)
                    .map(|r| format!("{r} TPS"))
                    .unwrap_or_default()
            } else {
                String::new()
            }
        })
        .y_label_formatter(&|y| {
            if *y >= 1000.0 {
                format!("{:.0}s", y / 1000.0)
            } else if *y >= 1.0 {
                format!("{y:.0}")
            } else {
                format!("{y:.1}")
            }
        })
        .axis_desc_style(font_sans(14).color(&BLACK))
        .label_style(font_sans(12).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    // 100 ms SLA threshold line.
    chart
        .draw_series(DashedLineSeries::new(
            vec![
                (0.0, W1_LATENCY_P99_LIMIT_MS),
                (rates.len() as f64, W1_LATENCY_P99_LIMIT_MS),
            ],
            6,
            4,
            ShapeStyle::from(&RGBColor(185, 28, 28)).stroke_width(2),
        ))
        .map_err(map_plot_err)?
        .label("SLA p99 <= 100 ms")
        .legend(|(x, y)| {
            PathElement::new(
                vec![(x, y), (x + 16, y)],
                ShapeStyle::from(&RGBColor(185, 28, 28)).stroke_width(2),
            )
        });

    let n_g = groups.len().max(1) as f64;
    let span = 0.80;
    let pad = (1.0 - span) / 2.0;
    let slot = span / n_g;
    let half_w = (slot * 0.36).min(0.045);

    for (g_idx, g) in groups.iter().enumerate() {
        let color = group_color(g);
        let light = color.mix(0.30);
        let mut boxes = Vec::new();
        let mut whiskers = Vec::new();
        let mut p50_dots = Vec::new();
        let mut p95_ticks = Vec::new();

        for (r_idx, &rate) in rates.iter().enumerate() {
            let Some(row) = rows.iter().find(|r| r.group == *g && r.rate == rate) else {
                continue;
            };
            let cx = r_idx as f64 + pad + (g_idx as f64 + 0.5) * slot;
            let p50 = row.p50_ms.max(y_min);
            let p95 = row.p95_ms.max(p50);
            let p99 = row.p99_ms.max(p95);
            let p999 = row.p999_ms.max(p99);

            // Box from p50 to p99.
            boxes.push(Rectangle::new(
                [(cx - half_w, p50), (cx + half_w, p99)],
                light.filled(),
            ));
            boxes.push(Rectangle::new(
                [(cx - half_w, p50), (cx + half_w, p99)],
                color.stroke_width(1),
            ));
            // Whisker from p99 to p99.9.
            whiskers.push(PathElement::new(
                vec![(cx, p99), (cx, p999)],
                color.stroke_width(2),
            ));
            whiskers.push(PathElement::new(
                vec![(cx - half_w * 0.6, p999), (cx + half_w * 0.6, p999)],
                color.stroke_width(2),
            ));
            // Tick at p95 inside box.
            p95_ticks.push(PathElement::new(
                vec![(cx - half_w, p95), (cx + half_w, p95)],
                color.stroke_width(2),
            ));
            // Dot at p50.
            p50_dots.push(Circle::new((cx, p50), 3, color.filled()));
        }

        chart
            .draw_series(boxes)
            .map_err(map_plot_err)?
            .label(g.clone())
            .legend(move |(x, y)| Rectangle::new([(x, y - 5), (x + 14, y + 5)], color.filled()));
        chart.draw_series(whiskers).map_err(map_plot_err)?;
        chart.draw_series(p95_ticks).map_err(map_plot_err)?;
        chart.draw_series(p50_dots).map_err(map_plot_err)?;
    }

    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperLeft)
        .background_style(WHITE.mix(0.92))
        .border_style(RGBColor(209, 213, 219))
        .label_font(font_sans(12).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    root.present().map_err(map_plot_err)?;
    Ok(true)
}

// ---------- Chart 2: W1 Feature Freshness (p50 & p99 by rate tier) ----------

fn render_w1_freshness_chart(path: &Path, ds: &FraudDataset) -> Result<bool, BenchError> {
    let rows: Vec<&FreshnessCsvRow> = ds
        .freshness
        .iter()
        .filter(|r| r.source == "synthetic" && r.probes > 0)
        .collect();
    if rows.is_empty() {
        return Ok(false);
    }
    let rates: Vec<u32> = rows
        .iter()
        .map(|r| r.rate)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let groups = ordered_groups(rows.iter().map(|r| r.group.as_str()));

    let mut max_ms = 3_000.0f64;
    let mut min_ms = 10.0f64;
    for r in &rows {
        max_ms = max_ms.max(r.p99_ms);
        if r.p50_ms > 0.0 {
            min_ms = min_ms.min(r.p50_ms);
        }
    }
    let y_min = (min_ms * 0.5).clamp(1.0, 10.0);
    let y_max = 10f64.powf((max_ms * 1.4).log10().ceil());

    let width = (1100u32).max(rates.len() as u32 * 260 + 220);
    let height = 560u32;
    let root = SVGBackend::new(path, (width, height)).into_drawing_area();
    root.fill(&WHITE).map_err(map_plot_err)?;

    let mut chart = ChartBuilder::on(&root)
        .caption(
            "W1 Feature Freshness by Group & Rate (Bar = p50, Marker/Stem = p99, Log Scale)",
            font_sans_bold(18).color(&BLACK),
        )
        .margin(20)
        .margin_top(24)
        .margin_bottom(24)
        .x_label_area_size(48)
        .y_label_area_size(76)
        .build_cartesian_2d(0.0..(rates.len() as f64), (y_min..y_max).log_scale())
        .map_err(map_plot_err)?;

    chart
        .configure_mesh()
        .disable_x_mesh()
        .y_desc("Feature Freshness (ms, log)")
        .x_desc("Target Rate (TPS)")
        .x_labels(rates.len() * 2 + 1)
        .x_label_formatter(&|x| {
            let frac = x - x.floor();
            if (frac - 0.5).abs() < 0.05 {
                rates
                    .get(x.floor() as usize)
                    .map(|r| format!("{r} TPS"))
                    .unwrap_or_default()
            } else {
                String::new()
            }
        })
        .y_label_formatter(&|y| {
            if *y >= 1000.0 {
                format!("{:.0}s", y / 1000.0)
            } else {
                format!("{y:.0}")
            }
        })
        .axis_desc_style(font_sans(14).color(&BLACK))
        .label_style(font_sans(12).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    chart
        .draw_series(DashedLineSeries::new(
            vec![
                (0.0, W1_FRESHNESS_P99_LIMIT_MS),
                (rates.len() as f64, W1_FRESHNESS_P99_LIMIT_MS),
            ],
            6,
            4,
            ShapeStyle::from(&RGBColor(185, 28, 28)).stroke_width(2),
        ))
        .map_err(map_plot_err)?
        .label("SLA p99 <= 2000 ms")
        .legend(|(x, y)| {
            PathElement::new(
                vec![(x, y), (x + 16, y)],
                ShapeStyle::from(&RGBColor(185, 28, 28)).stroke_width(2),
            )
        });

    let n_g = groups.len().max(1) as f64;
    let span = 0.80;
    let pad = (1.0 - span) / 2.0;
    let slot = span / n_g;
    let half_w = (slot * 0.34).min(0.045);

    for (g_idx, g) in groups.iter().enumerate() {
        let color = group_color(g);
        let fill = color.mix(0.45);
        let mut bars = Vec::new();
        let mut stems = Vec::new();
        let mut p99_pts = Vec::new();

        for (r_idx, &rate) in rates.iter().enumerate() {
            let Some(row) = rows.iter().find(|r| r.group == *g && r.rate == rate) else {
                continue;
            };
            let cx = r_idx as f64 + pad + (g_idx as f64 + 0.5) * slot;
            let p50 = row.p50_ms.max(y_min);
            let p99 = row.p99_ms.max(p50);
            bars.push(Rectangle::new(
                [(cx - half_w, y_min), (cx + half_w, p50)],
                fill.filled(),
            ));
            bars.push(Rectangle::new(
                [(cx - half_w, y_min), (cx + half_w, p50)],
                color.stroke_width(1),
            ));
            stems.push(PathElement::new(
                vec![(cx, p50), (cx, p99)],
                color.stroke_width(2),
            ));
            p99_pts.push(Circle::new((cx, p99), 4, color.filled()));
        }

        chart
            .draw_series(bars)
            .map_err(map_plot_err)?
            .label(g.clone())
            .legend(move |(x, y)| Rectangle::new([(x, y - 5), (x + 14, y + 5)], color.filled()));
        chart.draw_series(stems).map_err(map_plot_err)?;
        chart.draw_series(p99_pts).map_err(map_plot_err)?;
    }

    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.92))
        .border_style(RGBColor(209, 213, 219))
        .label_font(font_sans(12).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    root.present().map_err(map_plot_err)?;
    Ok(true)
}

// ---------- Chart 3a & 3b: Max Sustainable Throughput (W1 & W2) ----------

fn render_max_sustainable_chart(
    path: &Path,
    rows: &[FraudSustainableRow],
    workload: &str,
) -> Result<bool, BenchError> {
    let mine: Vec<&FraudSustainableRow> = rows.iter().filter(|r| r.workload == workload).collect();
    if mine.is_empty() {
        return Ok(false);
    }
    let max_val = mine
        .iter()
        .map(|r| f64::from(r.max_sustainable_rate))
        .fold(500.0f64, f64::max);
    let y_max = nice_linear_ceiling(max_val * 1.2);

    let width = (980u32).max(mine.len() as u32 * 105 + 180);
    let height = 480u32;
    let root = SVGBackend::new(path, (width, height)).into_drawing_area();
    root.fill(&WHITE).map_err(map_plot_err)?;

    let title = if workload == "w1" {
        "W1 Max Sustainable Throughput (Decision p99 <= 100ms, Freshness p99 <= 2s, Settle <= 30s)"
    } else {
        "W2 Max Sustainable Throughput (Alert p99 <= 10s, Rate >= 99%, Settle <= 30s)"
    };
    let y_label = if workload == "w1" {
        "Max Sustainable Rate (TPS)"
    } else {
        "Max Sustainable Rate (events/s)"
    };

    let mut chart = ChartBuilder::on(&root)
        .caption(title, font_sans_bold(17).color(&BLACK))
        .margin(20)
        .margin_top(24)
        .margin_bottom(28)
        .x_label_area_size(56)
        .y_label_area_size(76)
        .build_cartesian_2d(0.0..(mine.len() as f64), 0.0..y_max)
        .map_err(map_plot_err)?;

    chart
        .configure_mesh()
        .disable_x_mesh()
        .y_desc(y_label)
        .x_desc("Group")
        .x_labels(mine.len() * 2 + 1)
        .x_label_formatter(&|x| {
            let frac = x - x.floor();
            if (frac - 0.5).abs() < 0.05 {
                mine.get(x.floor() as usize)
                    .map(|r| r.group.clone())
                    .unwrap_or_default()
            } else {
                String::new()
            }
        })
        .y_label_formatter(&|y| format!("{y:.0}"))
        .axis_desc_style(font_sans(14).color(&BLACK))
        .label_style(font_sans(11).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    for (idx, r) in mine.iter().enumerate() {
        let color = group_color(&r.group);
        let x0 = idx as f64 + 0.18;
        let x1 = idx as f64 + 0.82;
        let val = f64::from(r.max_sustainable_rate);
        chart
            .draw_series(std::iter::once(Rectangle::new(
                [(x0, 0.0), (x1, val)],
                color.filled(),
            )))
            .map_err(map_plot_err)?;
        let txt = if r.max_sustainable_rate == 0 {
            "<500".to_owned()
        } else {
            format!("{}", r.max_sustainable_rate)
        };
        chart
            .draw_series(std::iter::once(Text::new(
                txt,
                (idx as f64 + 0.34, val + y_max * 0.025),
                font_sans_bold(12).color(&RGBColor(31, 41, 55)),
            )))
            .map_err(map_plot_err)?;
    }

    root.present().map_err(map_plot_err)?;
    Ok(true)
}

// ---------- Chart 4: CPU Cores & Memory per 1000 TPS (Engine-only vs Full-stack) ----------

fn render_resource_per_1k_chart(
    path: &Path,
    ds: &FraudDataset,
    sust: &[FraudSustainableRow],
) -> Result<bool, BenchError> {
    // Pick each group's highest sustainable W1 synthetic tier (or lowest tested tier if none sustainable).
    let w1_res: Vec<&FraudResourceSummaryRow> = ds
        .resources
        .iter()
        .filter(|r| r.workload == "w1" && r.source == "synthetic" && r.achieved_rate >= 1.0)
        .collect();
    if w1_res.is_empty() {
        return Ok(false);
    }
    let groups = ordered_groups(w1_res.iter().map(|r| r.group.as_str()));
    let mut chosen: Vec<&FraudResourceSummaryRow> = Vec::new();
    for g in &groups {
        let max_s = sust
            .iter()
            .find(|s| s.group == *g && s.workload == "w1")
            .map_or(0, |s| s.max_sustainable_rate);
        let pick = if max_s > 0 {
            w1_res
                .iter()
                .find(|r| r.group == *g && r.rate == max_s)
                .copied()
        } else {
            w1_res.iter().find(|r| r.group == *g).copied()
        };
        if let Some(p) = pick {
            chosen.push(p);
        }
    }
    if chosen.is_empty() {
        return Ok(false);
    }

    let width = (1320u32).max(chosen.len() as u32 * 130 + 240);
    let height = 520u32;
    let root = SVGBackend::new(path, (width, height)).into_drawing_area();
    root.fill(&WHITE).map_err(map_plot_err)?;
    let (left, right) = root.split_horizontally(width / 2);

    // Left panel: CPU cores per 1,000 TPS (Engine vs Full Stack).
    let max_cpu = chosen
        .iter()
        .map(|r| r.stack_cpu_per_1k_tps)
        .fold(1.0f64, f64::max);
    let y_cpu = nice_linear_ceiling(max_cpu * 1.25);
    let mut c1 = ChartBuilder::on(&left)
        .caption(
            "CPU Cores per 1,000 TPS (W1 @ Max Sustainable Rate)",
            font_sans_bold(15).color(&BLACK),
        )
        .margin(16)
        .margin_top(22)
        .x_label_area_size(60)
        .y_label_area_size(64)
        .build_cartesian_2d(0.0..(chosen.len() as f64), 0.0..y_cpu)
        .map_err(map_plot_err)?;
    c1.configure_mesh()
        .disable_x_mesh()
        .y_desc("CPU Cores / 1k TPS")
        .x_labels(chosen.len() * 2 + 1)
        .x_label_formatter(&|x| {
            let frac = x - x.floor();
            if (frac - 0.5).abs() < 0.05 {
                chosen
                    .get(x.floor() as usize)
                    .map(|r| format!("{}\n(@{})", r.group, r.rate))
                    .unwrap_or_default()
            } else {
                String::new()
            }
        })
        .y_label_formatter(&|y| format!("{y:.1}"))
        .axis_desc_style(font_sans(13).color(&BLACK))
        .label_style(font_sans(10).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    let eng_color = RGBColor(37, 99, 235);
    let stack_color = RGBColor(148, 163, 184);
    c1.draw_series(chosen.iter().enumerate().map(|(i, r)| {
        Rectangle::new(
            [
                (i as f64 + 0.14, 0.0),
                (i as f64 + 0.48, r.engine_cpu_per_1k_tps),
            ],
            eng_color.filled(),
        )
    }))
    .map_err(map_plot_err)?
    .label("Engine only")
    .legend(move |(x, y)| Rectangle::new([(x, y - 5), (x + 14, y + 5)], eng_color.filled()));

    c1.draw_series(chosen.iter().enumerate().map(|(i, r)| {
        Rectangle::new(
            [
                (i as f64 + 0.52, 0.0),
                (i as f64 + 0.86, r.stack_cpu_per_1k_tps),
            ],
            stack_color.filled(),
        )
    }))
    .map_err(map_plot_err)?
    .label("Full stack (+MQ, Redis, Lakehouse)")
    .legend(move |(x, y)| Rectangle::new([(x, y - 5), (x + 14, y + 5)], stack_color.filled()));

    c1.configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.9))
        .border_style(RGBColor(209, 213, 219))
        .label_font(font_sans(11).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    // Right panel: Peak Memory GiB per 1,000 TPS (Engine vs Full Stack).
    let max_gib = chosen
        .iter()
        .map(|r| r.stack_mem_per_1k_tps_mib / 1024.0)
        .fold(1.0f64, f64::max);
    let y_gib = nice_linear_ceiling(max_gib * 1.25);
    let mut c2 = ChartBuilder::on(&right)
        .caption(
            "Peak Memory (GiB) per 1,000 TPS (W1 @ Max Sustainable Rate)",
            font_sans_bold(15).color(&BLACK),
        )
        .margin(16)
        .margin_top(22)
        .x_label_area_size(60)
        .y_label_area_size(64)
        .build_cartesian_2d(0.0..(chosen.len() as f64), 0.0..y_gib)
        .map_err(map_plot_err)?;
    c2.configure_mesh()
        .disable_x_mesh()
        .y_desc("Peak Memory (GiB / 1k TPS)")
        .x_labels(chosen.len() * 2 + 1)
        .x_label_formatter(&|x| {
            let frac = x - x.floor();
            if (frac - 0.5).abs() < 0.05 {
                chosen
                    .get(x.floor() as usize)
                    .map(|r| format!("{}\n(@{})", r.group, r.rate))
                    .unwrap_or_default()
            } else {
                String::new()
            }
        })
        .y_label_formatter(&|y| format!("{y:.1}"))
        .axis_desc_style(font_sans(13).color(&BLACK))
        .label_style(font_sans(10).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    let mem_eng = RGBColor(16, 185, 129);
    let mem_stack = RGBColor(148, 163, 184);
    c2.draw_series(chosen.iter().enumerate().map(|(i, r)| {
        Rectangle::new(
            [
                (i as f64 + 0.14, 0.0),
                (i as f64 + 0.48, r.engine_mem_per_1k_tps_mib / 1024.0),
            ],
            mem_eng.filled(),
        )
    }))
    .map_err(map_plot_err)?
    .label("Engine only")
    .legend(move |(x, y)| Rectangle::new([(x, y - 5), (x + 14, y + 5)], mem_eng.filled()));

    c2.draw_series(chosen.iter().enumerate().map(|(i, r)| {
        Rectangle::new(
            [
                (i as f64 + 0.52, 0.0),
                (i as f64 + 0.86, r.stack_mem_per_1k_tps_mib / 1024.0),
            ],
            mem_stack.filled(),
        )
    }))
    .map_err(map_plot_err)?
    .label("Full stack (+MQ, Redis, Lakehouse)")
    .legend(move |(x, y)| Rectangle::new([(x, y - 5), (x + 14, y + 5)], mem_stack.filled()));

    c2.configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.9))
        .border_style(RGBColor(209, 213, 219))
        .label_font(font_sans(11).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    root.present().map_err(map_plot_err)?;
    Ok(true)
}

// ---------- Chart 5: W2 Alert Latency (p50 & worst-rule p99 by rate tier) ----------

fn render_w2_alert_latency_chart(path: &Path, ds: &FraudDataset) -> Result<bool, BenchError> {
    let rows: Vec<&AlertCsvRow> = ds
        .alerts
        .iter()
        .filter(|r| r.source == "synthetic" && r.alerts > 0)
        .collect();
    if rows.is_empty() {
        return Ok(false);
    }
    // Collapse across the 3 rules per (group, rate): weighted p50 proxy = median of rule p50s,
    // worst-case p99 = max rule p99 (since sustainability requires every rule p99 <= 10s).
    let mut agg: BTreeMap<(String, u32), (f64, f64)> = BTreeMap::new();
    let mut by_key: BTreeMap<(String, u32), Vec<&AlertCsvRow>> = BTreeMap::new();
    for r in &rows {
        by_key.entry((r.group.clone(), r.rate)).or_default().push(r);
    }
    let mut max_ms = 12_000.0f64;
    let mut min_ms = 10.0f64;
    for (k, v) in by_key {
        let p50 = median_f64(v.iter().map(|x| x.p50_ms).collect());
        let p99 = v.iter().map(|x| x.p99_ms).fold(0.0f64, f64::max);
        max_ms = max_ms.max(p99);
        if p50 > 0.0 {
            min_ms = min_ms.min(p50);
        }
        agg.insert(k, (p50, p99));
    }

    let rates: Vec<u32> = agg
        .keys()
        .map(|(_, r)| *r)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let groups = ordered_groups(agg.keys().map(|(g, _)| g.as_str()));

    let y_min = (min_ms * 0.5).clamp(1.0, 10.0);
    let y_max = 10f64.powf((max_ms * 1.4).log10().ceil());
    let width = (1100u32).max(rates.len() as u32 * 260 + 220);
    let height = 560u32;
    let root = SVGBackend::new(path, (width, height)).into_drawing_area();
    root.fill(&WHITE).map_err(map_plot_err)?;

    let mut chart = ChartBuilder::on(&root)
        .caption(
            "W2 Alert Latency by Group & Rate (Bar = Rule-Median p50, Dot = Worst-Rule p99, Log Scale)",
            font_sans_bold(17).color(&BLACK),
        )
        .margin(20)
        .margin_top(24)
        .margin_bottom(24)
        .x_label_area_size(48)
        .y_label_area_size(76)
        .build_cartesian_2d(0.0..(rates.len() as f64), (y_min..y_max).log_scale())
        .map_err(map_plot_err)?;

    chart
        .configure_mesh()
        .disable_x_mesh()
        .y_desc("Alert Latency (ms, log)")
        .x_desc("Target Rate (events/s)")
        .x_labels(rates.len() * 2 + 1)
        .x_label_formatter(&|x| {
            let frac = x - x.floor();
            if (frac - 0.5).abs() < 0.05 {
                rates
                    .get(x.floor() as usize)
                    .map(|r| format!("{r}/s"))
                    .unwrap_or_default()
            } else {
                String::new()
            }
        })
        .y_label_formatter(&|y| {
            if *y >= 1000.0 {
                format!("{:.0}s", y / 1000.0)
            } else {
                format!("{y:.0}")
            }
        })
        .axis_desc_style(font_sans(14).color(&BLACK))
        .label_style(font_sans(12).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    chart
        .draw_series(DashedLineSeries::new(
            vec![
                (0.0, W2_ALERT_P99_LIMIT_MS),
                (rates.len() as f64, W2_ALERT_P99_LIMIT_MS),
            ],
            6,
            4,
            ShapeStyle::from(&RGBColor(185, 28, 28)).stroke_width(2),
        ))
        .map_err(map_plot_err)?
        .label("SLA p99 <= 10 s")
        .legend(|(x, y)| {
            PathElement::new(
                vec![(x, y), (x + 16, y)],
                ShapeStyle::from(&RGBColor(185, 28, 28)).stroke_width(2),
            )
        });

    let n_g = groups.len().max(1) as f64;
    let span = 0.80;
    let pad = (1.0 - span) / 2.0;
    let slot = span / n_g;
    let half_w = (slot * 0.34).min(0.045);

    for (g_idx, g) in groups.iter().enumerate() {
        let color = group_color(g);
        let fill = color.mix(0.45);
        let mut bars = Vec::new();
        let mut stems = Vec::new();
        let mut dots = Vec::new();

        for (r_idx, &rate) in rates.iter().enumerate() {
            let Some(&(p50, p99)) = agg.get(&(g.clone(), rate)) else {
                continue;
            };
            let cx = r_idx as f64 + pad + (g_idx as f64 + 0.5) * slot;
            let p50 = p50.max(y_min);
            let p99 = p99.max(p50);
            bars.push(Rectangle::new(
                [(cx - half_w, y_min), (cx + half_w, p50)],
                fill.filled(),
            ));
            bars.push(Rectangle::new(
                [(cx - half_w, y_min), (cx + half_w, p50)],
                color.stroke_width(1),
            ));
            stems.push(PathElement::new(
                vec![(cx, p50), (cx, p99)],
                color.stroke_width(2),
            ));
            dots.push(Circle::new((cx, p99), 4, color.filled()));
        }

        chart
            .draw_series(bars)
            .map_err(map_plot_err)?
            .label(g.clone())
            .legend(move |(x, y)| Rectangle::new([(x, y - 5), (x + 14, y + 5)], color.filled()));
        chart.draw_series(stems).map_err(map_plot_err)?;
        chart.draw_series(dots).map_err(map_plot_err)?;
    }

    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.92))
        .border_style(RGBColor(209, 213, 219))
        .label_font(font_sans(12).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    root.present().map_err(map_plot_err)?;
    Ok(true)
}

// ---------- Chart 6: Burst Detection & Prior-Txn Visibility vs Feature Freshness ----------

fn render_burst_detection_chart(path: &Path, ds: &FraudDataset) -> Result<bool, BenchError> {
    let mut pts: Vec<(String, u32, f64, f64, f64)> = Vec::new();
    for d in ds
        .detection
        .iter()
        .filter(|d| d.source == "synthetic" && d.fraud_type == "burst" && d.txns > 0)
    {
        if let Some(f) = ds.freshness.iter().find(|f| {
            f.group == d.group && f.source == d.source && f.rate == d.rate && f.probes > 0
        }) {
            pts.push((
                d.group.clone(),
                d.rate,
                f.p50_ms.max(1.0),
                d.mean_seen_ratio * 100.0,
                d.recall * 100.0,
            ));
        }
    }
    if pts.is_empty() {
        return Ok(false);
    }

    let min_x = pts.iter().map(|p| p.2).fold(10.0f64, f64::min);
    let max_x = pts.iter().map(|p| p.2).fold(1000.0f64, f64::max);
    let x_lo = (min_x * 0.5).clamp(1.0, 10.0);
    let x_hi = 10f64.powf((max_x * 1.6).log10().ceil());

    let width = 1060u32;
    let height = 520u32;
    let root = SVGBackend::new(path, (width, height)).into_drawing_area();
    root.fill(&WHITE).map_err(map_plot_err)?;

    let mut chart = ChartBuilder::on(&root)
        .caption(
            "Burst Fraud Detection: Prior-Txn Visibility (Filled) & Recall (Hollow) vs Feature Freshness p50",
            font_sans_bold(16).color(&BLACK),
        )
        .margin(20)
        .margin_top(24)
        .margin_bottom(24)
        .x_label_area_size(48)
        .y_label_area_size(72)
        .build_cartesian_2d((x_lo..x_hi).log_scale(), 0.0..105.0)
        .map_err(map_plot_err)?;

    chart
        .configure_mesh()
        .x_desc("Feature Freshness p50 (ms, log scale)")
        .y_desc("Prior-Txn Seen Ratio / Burst Recall (%)")
        .x_label_formatter(&|x| {
            if *x >= 1000.0 {
                format!("{:.0}s", x / 1000.0)
            } else {
                format!("{x:.0}ms")
            }
        })
        .y_label_formatter(&|y| format!("{y:.0}%"))
        .axis_desc_style(font_sans(14).color(&BLACK))
        .label_style(font_sans(12).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    let groups = ordered_groups(pts.iter().map(|p| p.0.as_str()));
    for g in &groups {
        let color = group_color(g);
        let mut mine: Vec<(f64, f64, f64, u32)> = pts
            .iter()
            .filter(|p| p.0 == *g)
            .map(|p| (p.2, p.3, p.4, p.1))
            .collect();
        mine.sort_by(|a, b| a.0.total_cmp(&b.0));

        // Connect points per group for seen_ratio.
        chart
            .draw_series(LineSeries::new(
                mine.iter().map(|(x, seen, _, _)| (*x, *seen)),
                color.stroke_width(2),
            ))
            .map_err(map_plot_err)?
            .label(g.clone())
            .legend(move |(x, y)| {
                PathElement::new(vec![(x, y), (x + 16, y)], color.stroke_width(3))
            });

        chart
            .draw_series(
                mine.iter()
                    .map(|(x, seen, _, _)| Circle::new((*x, *seen), 5, color.filled())),
            )
            .map_err(map_plot_err)?;

        chart
            .draw_series(
                mine.iter()
                    .map(|(x, _, rec, _)| Circle::new((*x, *rec), 5, color.stroke_width(2))),
            )
            .map_err(map_plot_err)?;
    }

    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.92))
        .border_style(RGBColor(209, 213, 219))
        .label_font(font_sans(12).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    root.present().map_err(map_plot_err)?;
    Ok(true)
}

fn csv_to_markdown(path: &Path) -> Result<String, BenchError> {
    let mut r = csv::Reader::from_path(path).map_err(|e| BenchError::Csv(e.to_string()))?;
    let headers: Vec<String> = r
        .headers()
        .map_err(|e| BenchError::Csv(e.to_string()))?
        .iter()
        .map(str::to_owned)
        .collect();
    let mut out = format!(
        "| {} |\n|{}\n",
        headers.join(" | "),
        " --- |".repeat(headers.len())
    );
    for rec in r.records() {
        let rec = rec.map_err(|e| BenchError::Csv(e.to_string()))?;
        let cells: Vec<&str> = rec.iter().collect();
        out.push_str(&format!("| {} |\n", cells.join(" | ")));
    }
    Ok(out)
}

pub fn generate_fraud_report(options: &ReportOptions) -> Result<GeneratedReport, BenchError> {
    let dir = &options.results_dir;
    fs::create_dir_all(&options.output_dir).map_err(|source| BenchError::Io {
        path: options.output_dir.clone(),
        source,
    })?;
    let charts_dir = options.output_dir.join("charts");
    fs::create_dir_all(&charts_dir).map_err(|source| BenchError::Io {
        path: charts_dir.clone(),
        source,
    })?;

    let ds = load_dataset(dir);
    let sust = compute_max_sustainable(&ds, "synthetic");

    // Write consolidated summary CSVs into output_dir (skip empty tables).
    if !ds.throughput.is_empty() {
        write_csv_vec(
            &options.output_dir.join("fraud_throughput.csv"),
            &ds.throughput,
        )?;
    }
    if !ds.latency.is_empty() {
        write_csv_vec(&options.output_dir.join("fraud_latency.csv"), &ds.latency)?;
    }
    if !ds.freshness.is_empty() {
        write_csv_vec(
            &options.output_dir.join("fraud_freshness.csv"),
            &ds.freshness,
        )?;
    }
    if !ds.detection.is_empty() {
        write_csv_vec(
            &options.output_dir.join("fraud_detection.csv"),
            &ds.detection,
        )?;
    }
    if !ds.alerts.is_empty() {
        write_csv_vec(&options.output_dir.join("fraud_alerts.csv"), &ds.alerts)?;
    }
    if !ds.check.is_empty() {
        write_csv_vec(&options.output_dir.join("fraud_check.csv"), &ds.check)?;
    }
    if !ds.resources.is_empty() {
        write_csv_vec(
            &options.output_dir.join("fraud_resources_summary.csv"),
            &ds.resources,
        )?;
    }
    if !sust.is_empty() {
        write_csv_vec(&options.output_dir.join("fraud_sustainable_max.csv"), &sust)?;
    }
    if !ds.cold_idle.is_empty() {
        write_csv_vec(
            &options.output_dir.join("fraud_cold_idle.csv"),
            &ds.cold_idle,
        )?;
    }

    // Generate all T37 SVG charts.
    let mut chart_paths = Vec::new();
    let chart_specs: [(&str, &str, bool); 7] = [
        (
            "w1_decision_latency.svg",
            "W1 Decision Latency Distribution",
            render_w1_latency_chart(&charts_dir.join("w1_decision_latency.svg"), &ds)?,
        ),
        (
            "w1_feature_freshness.svg",
            "W1 Feature Freshness",
            render_w1_freshness_chart(&charts_dir.join("w1_feature_freshness.svg"), &ds)?,
        ),
        (
            "max_sustainable_throughput_w1.svg",
            "W1 Max Sustainable Throughput",
            render_max_sustainable_chart(
                &charts_dir.join("max_sustainable_throughput_w1.svg"),
                &sust,
                "w1",
            )?,
        ),
        (
            "max_sustainable_throughput_w2.svg",
            "W2 Max Sustainable Throughput",
            render_max_sustainable_chart(
                &charts_dir.join("max_sustainable_throughput_w2.svg"),
                &sust,
                "w2",
            )?,
        ),
        (
            "resource_per_1k_tps.svg",
            "CPU & Memory per 1,000 TPS (Engine vs Full Stack)",
            render_resource_per_1k_chart(&charts_dir.join("resource_per_1k_tps.svg"), &ds, &sust)?,
        ),
        (
            "w2_alert_latency.svg",
            "W2 Alert Latency",
            render_w2_alert_latency_chart(&charts_dir.join("w2_alert_latency.svg"), &ds)?,
        ),
        (
            "burst_detection_vs_freshness.svg",
            "Burst Detection vs Feature Freshness",
            render_burst_detection_chart(
                &charts_dir.join("burst_detection_vs_freshness.svg"),
                &ds,
            )?,
        ),
    ];

    let mut md = String::from("# Fraud benchmark results\n\n");
    if let Some(m) = ds.manifests.first() {
        let field = |k: &str| {
            m.get(k)
                .map_or_else(String::new, |v| v.to_string().trim_matches('"').to_owned())
        };
        if ds.manifests.len() == 1 {
            let _ = writeln!(
                md,
                "- group: {}\n- workload: {}\n- source: {}\n- CPU layout: {} (stack {}, load {}, taskset {})\n- sampler: {}\n- git: {}\n",
                m.pointer("/group/name")
                    .and_then(|v| v.as_str())
                    .unwrap_or(""),
                field("workload"),
                field("source"),
                field("layout"),
                field("stack_cpus"),
                field("load_cpus"),
                field("taskset"),
                field("sampler"),
                field("git_commit"),
            );
        } else {
            let _ = writeln!(
                md,
                "- consolidated runs: {}\n- CPU layout: {} (stack {}, load {}, taskset {})\n- sampler: {}\n- git: {}\n",
                ds.manifests.len(),
                field("layout"),
                field("stack_cpus"),
                field("load_cpus"),
                field("taskset"),
                field("sampler"),
                field("git_commit"),
            );
        }
    }

    let rendered_charts: Vec<(&str, &str)> = chart_specs
        .iter()
        .filter(|(_, _, ok)| *ok)
        .map(|(f, title, _)| (*f, *title))
        .collect();
    if !rendered_charts.is_empty() {
        md.push_str("## Charts\n\n");
        for (file, title) in &rendered_charts {
            let _ = writeln!(md, "### {title}\n\n![{title}](charts/{file})\n");
            chart_paths.push(charts_dir.join(file));
        }
    }

    if !sust.is_empty() {
        md.push_str("## Max sustainable throughput\n\n");
        md.push_str(&csv_to_markdown(
            &options.output_dir.join("fraud_sustainable_max.csv"),
        )?);
        md.push('\n');
    }

    if !ds.resources.is_empty() {
        md.push_str("## Resource summary (measure phase)\n\n");
        md.push_str(&csv_to_markdown(
            &options.output_dir.join("fraud_resources_summary.csv"),
        )?);
        md.push('\n');
    }

    for (file, title) in FRAUD_TABLES {
        if file == "resources.csv" {
            let path = dir.join(file);
            if path.is_file() {
                md.push_str(&format!("## {title}\n\n"));
                md.push_str("Per-container 1 s samples are in `resources.csv` (phases: warmup / measure / drain).\n\n");
            }
            continue;
        }
        let path = options.output_dir.join(file);
        if !path.is_file() {
            continue;
        }
        md.push_str(&format!("## {title}\n\n"));
        md.push_str(&csv_to_markdown(&path)?);
        md.push('\n');
    }

    if !ds.cold_idle.is_empty() {
        md.push_str("## Cold start and idle memory\n\n");
        md.push_str(&csv_to_markdown(
            &options.output_dir.join("fraud_cold_idle.csv"),
        )?);
        md.push('\n');
    }

    let readme_path = options.output_dir.join("README.md");
    fs::write(&readme_path, md).map_err(|source| BenchError::Io {
        path: readme_path.clone(),
        source,
    })?;
    Ok(GeneratedReport {
        readme_path,
        chart_paths,
        comparison: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_fraud_tables() -> Result<(), BenchError> {
        let dir = tempfile::tempdir().map_err(|source| BenchError::Io {
            path: "tmp".into(),
            source,
        })?;
        let p = dir.path();
        let io = |path: &Path, e| BenchError::Io {
            path: path.to_path_buf(),
            source: e,
        };
        fs::write(
            p.join("manifest.json"),
            r#"{"kind":"fraud","group":{"name":"ref"},"workload":"w1","source":"synthetic"}"#,
        )
        .map_err(|e| io(p, e))?;
        fs::write(
            p.join("fraud_check.csv"),
            "group,workload,source,rate,table,expected_rows,actual_rows,mismatches,status\nref,w1,synthetic,500,w1_bucket,10,10,0,MATCH\n",
        )
        .map_err(|e| io(p, e))?;
        assert!(is_fraud_results(p));
        let opts = ReportOptions::new(p.to_path_buf(), p.join("report"));
        let r = generate_fraud_report(&opts)?;
        let text = fs::read_to_string(&r.readme_path).map_err(|e| io(p, e))?;
        assert!(text.contains("| ref | w1 | synthetic | 500 | w1_bucket | 10 | 10 | 0 | MATCH |"));
        assert!(text.contains("- group: ref"));
        assert!(!is_fraud_results(&p.join("report")));
        Ok(())
    }

    #[test]
    fn renders_all_seven_t37_svg_charts_from_multi_group_suite() -> Result<(), BenchError> {
        let dir = tempfile::tempdir().map_err(|source| BenchError::Io {
            path: "tmp".into(),
            source,
        })?;
        let root = dir.path();
        let io = |path: &Path, e| BenchError::Io {
            path: path.to_path_buf(),
            source: e,
        };
        // Populate two synthetic groups across W1 and W2 in nested rate directories.
        for (group, lat99, fresh50, fresh99, seen, recall, alert99) in [
            ("r-redis", 12.0, 220.0, 480.0, 0.88, 0.65, 320.0),
            ("f-tuned", 4.0, 14.0, 45.0, 0.98, 0.82, 410.0),
        ] {
            let w1_dir = root.join(group).join("w1").join("rate_1000");
            fs::create_dir_all(&w1_dir).map_err(|e| io(&w1_dir, e))?;
            fs::write(
                w1_dir.join("manifest.json"),
                format!(
                    r#"{{"kind":"fraud","group":{{"name":"{group}"}},"workload":"w1","source":"synthetic","layout":"vcpu8","stack_cpus":"0,1,4,5","load_cpus":"2,3,6,7","taskset":true,"sampler":"cgroup-v2","git_commit":"abc1234"}}"#
                ),
            )
            .map_err(|e| io(&w1_dir, e))?;
            fs::write(
                w1_dir.join("fraud_throughput.csv"),
                format!(
                    "group,workload,source,rate,measure_secs,sent,completed,errors,achieved_rate,ref_late,engine_late,settle_secs,check,offline_decisions\n{group},w1,synthetic,1000,600.0,600000,600000,0,1000.0,0,0,8.0,MATCH,MATCH (10000)\n"
                ),
            )
            .map_err(|e| io(&w1_dir, e))?;
            fs::write(
                w1_dir.join("fraud_latency.csv"),
                format!(
                    "group,workload,source,rate,stage,count,errors,p50_ms,p95_ms,p99_ms,p999_ms,max_ms,mean_ms\n{group},w1,synthetic,1000,client,600000,0,2.5,6.0,{lat99},24.0,40.0,3.1\n"
                ),
            )
            .map_err(|e| io(&w1_dir, e))?;
            fs::write(
                w1_dir.join("fraud_freshness.csv"),
                format!(
                    "group,source,rate,probes,timeouts,p50_ms,p95_ms,p99_ms,max_ms\n{group},synthetic,1000,600,0,{fresh50},300.0,{fresh99},700.0\n"
                ),
            )
            .map_err(|e| io(&w1_dir, e))?;
            fs::write(
                w1_dir.join("fraud_detection.csv"),
                format!(
                    "group,source,rate,fraud_type,txns,flagged,recall,missed_should_flag,mean_seen_ratio\n{group},synthetic,1000,burst,200,150,{recall},10,{seen}\n"
                ),
            )
            .map_err(|e| io(&w1_dir, e))?;
            fs::write(
                w1_dir.join("resources.csv"),
                format!(
                    "stack,scale,phase,ts,container,mem_bytes,cpu_usec\n\
                     {group},1000,measure,2026-12-10T00:00:00.000Z,risingwave-compute,536870912,1000000\n\
                     {group},1000,measure,2026-12-10T00:00:01.000Z,risingwave-compute,644245094,2200000\n\
                     {group},1000,measure,2026-12-10T00:00:00.000Z,redpanda,268435456,500000\n\
                     {group},1000,measure,2026-12-10T00:00:01.000Z,redpanda,268435456,800000\n"
                ),
            )
            .map_err(|e| io(&w1_dir, e))?;

            let w2_dir = root.join(group).join("w2").join("rate_1000");
            fs::create_dir_all(&w2_dir).map_err(|e| io(&w2_dir, e))?;
            fs::write(
                w2_dir.join("manifest.json"),
                format!(
                    r#"{{"kind":"fraud","group":{{"name":"{group}"}},"workload":"w2","source":"synthetic"}}"#
                ),
            )
            .map_err(|e| io(&w2_dir, e))?;
            fs::write(
                w2_dir.join("fraud_throughput.csv"),
                format!(
                    "group,workload,source,rate,measure_secs,sent,completed,errors,achieved_rate,ref_late,engine_late,settle_secs,check,offline_decisions\n{group},w2,synthetic,1000,600.0,600000,600000,0,1000.0,0,0,10.0,MATCH,skipped\n"
                ),
            )
            .map_err(|e| io(&w2_dir, e))?;
            fs::write(
                w2_dir.join("fraud_alerts.csv"),
                format!(
                    "group,source,rate,rule,alerts,unmatched,p50_ms,p95_ms,p99_ms,max_ms\n{group},synthetic,1000,fan_in,1000,0,25.0,120.0,{alert99},900.0\n"
                ),
            )
            .map_err(|e| io(&w2_dir, e))?;
        }
        fs::write(root.join("suite_progress.json"), "{}").map_err(|e| io(root, e))?;
        assert!(is_fraud_results(root));

        let out_dir = root.join("report_out");
        let generated =
            generate_fraud_report(&ReportOptions::new(root.to_path_buf(), out_dir.clone()))?;
        assert_eq!(generated.chart_paths.len(), 7);
        for p in &generated.chart_paths {
            let svg = fs::read_to_string(p).map_err(|e| io(p, e))?;
            assert!(
                svg.contains("<svg"),
                "expected valid SVG at {}",
                p.display()
            );
        }
        assert!(out_dir.join("fraud_resources_summary.csv").is_file());
        assert!(out_dir.join("fraud_sustainable_max.csv").is_file());
        Ok(())
    }

    #[test]
    fn error_tier_without_throughput_row_sets_highest_rate_and_limiting_reason()
    -> Result<(), BenchError> {
        let dir = tempfile::tempdir().map_err(|source| BenchError::Io {
            path: "tmp".into(),
            source,
        })?;
        let root = dir.path();
        let io = |path: &Path, e| BenchError::Io {
            path: path.to_path_buf(),
            source: e,
        };

        let r500 = root.join("f-tuned-kafka").join("w1").join("rate_500");
        fs::create_dir_all(&r500).map_err(|e| io(&r500, e))?;
        fs::write(
            r500.join("manifest.json"),
            r#"{"kind":"fraud","group":{"name":"f-tuned-kafka"},"workload":"w1","source":"synthetic","tiers":[{"rate":500,"check":"MATCH","offline_decisions":"MATCH (10000)","sustainable":true}]}"#,
        )
        .map_err(|e| io(&r500, e))?;
        fs::write(
            r500.join("fraud_throughput.csv"),
            "group,workload,source,rate,measure_secs,sent,completed,errors,achieved_rate,ref_late,engine_late,settle_secs,check,offline_decisions\n\
             f-tuned-kafka,w1,synthetic,500,600.0,300000,300000,0,500.0,0,0,3.0,MATCH,MATCH (10000)\n",
        )
        .map_err(|e| io(&r500, e))?;
        fs::write(
            r500.join("fraud_latency.csv"),
            "group,workload,source,rate,stage,count,errors,p50_ms,p95_ms,p99_ms,p999_ms,max_ms,mean_ms\n\
             f-tuned-kafka,w1,synthetic,500,client,300000,0,1.8,3.0,4.0,8.0,12.0,2.1\n",
        )
        .map_err(|e| io(&r500, e))?;
        fs::write(
            r500.join("fraud_freshness.csv"),
            "group,source,rate,probes,timeouts,p50_ms,p95_ms,p99_ms,max_ms\n\
             f-tuned-kafka,synthetic,500,600,0,15.0,80.0,120.0,200.0\n",
        )
        .map_err(|e| io(&r500, e))?;

        // Rate 1000 failed with ERROR before writing fraud_throughput.csv.
        let r1000 = root.join("f-tuned-kafka").join("w1").join("rate_1000");
        fs::create_dir_all(&r1000).map_err(|e| io(&r1000, e))?;
        fs::write(
            r1000.join("manifest.json"),
            r#"{"kind":"fraud","group":{"name":"f-tuned-kafka"},"workload":"w1","source":"synthetic","tiers":[{"rate":1000,"check":"ERROR","offline_decisions":"skipped","error":"Redis error: Connection refused (os error 111)","sustainable":false,"unsustainable_reasons":["tier failed: Redis error: Connection refused (os error 111)"]}]}"#,
        )
        .map_err(|e| io(&r1000, e))?;

        let ds = load_dataset(root);
        let sust = compute_max_sustainable(&ds, "synthetic");
        assert_eq!(sust.len(), 1);
        assert_eq!(sust[0].max_sustainable_rate, 500);
        assert_eq!(sust[0].highest_tested_rate, 1000);
        assert!(sust[0].limiting_reason.contains("@1000"));
        assert!(sust[0].limiting_reason.contains("check=ERROR"));
        assert!(sust[0].limiting_reason.contains("Connection refused"));
        Ok(())
    }

    #[test]
    fn w1_offline_mismatch_is_excluded_from_max_sustainable() -> Result<(), BenchError> {
        let dir = tempfile::tempdir().map_err(|source| BenchError::Io {
            path: "tmp".into(),
            source,
        })?;
        let root = dir.path();
        let io = |path: &Path, e| BenchError::Io {
            path: path.to_path_buf(),
            source: e,
        };

        for (rate, offline) in [
            (500u32, "MATCH (10000)"),
            (1000u32, "MISMATCH (9900/10000)"),
        ] {
            let rdir = root.join("r-redis").join("w1").join(format!("rate_{rate}"));
            fs::create_dir_all(&rdir).map_err(|e| io(&rdir, e))?;
            fs::write(
                rdir.join("manifest.json"),
                r#"{"kind":"fraud","group":{"name":"r-redis"},"workload":"w1","source":"synthetic"}"#,
            )
            .map_err(|e| io(&rdir, e))?;
            fs::write(
                rdir.join("fraud_throughput.csv"),
                format!(
                    "group,workload,source,rate,measure_secs,sent,completed,errors,achieved_rate,ref_late,engine_late,settle_secs,check,offline_decisions\n\
                     r-redis,w1,synthetic,{rate},600.0,300000,300000,0,{rate}.0,0,0,3.0,MATCH,{offline}\n"
                ),
            )
            .map_err(|e| io(&rdir, e))?;
            fs::write(
                rdir.join("fraud_latency.csv"),
                format!(
                    "group,workload,source,rate,stage,count,errors,p50_ms,p95_ms,p99_ms,p999_ms,max_ms,mean_ms\n\
                     r-redis,w1,synthetic,{rate},client,300000,0,2.0,4.0,5.0,10.0,20.0,2.5\n"
                ),
            )
            .map_err(|e| io(&rdir, e))?;
            fs::write(
                rdir.join("fraud_freshness.csv"),
                format!(
                    "group,source,rate,probes,timeouts,p50_ms,p95_ms,p99_ms,max_ms\n\
                     r-redis,synthetic,{rate},600,0,100.0,300.0,500.0,800.0\n"
                ),
            )
            .map_err(|e| io(&rdir, e))?;
        }

        let ds = load_dataset(root);
        let sust = compute_max_sustainable(&ds, "synthetic");
        assert_eq!(sust.len(), 1);
        assert_eq!(sust[0].max_sustainable_rate, 500);
        assert_eq!(sust[0].highest_tested_rate, 1000);
        assert!(sust[0].limiting_reason.contains("@1000"));
        assert!(
            sust[0]
                .limiting_reason
                .contains("offline=MISMATCH (9900/10000)")
        );
        Ok(())
    }
}
