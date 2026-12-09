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
use serde::Deserialize;

use crate::{BenchError, Stats, manifest::ArtifactSizeRecord, workload::Workload};

/// Relative deviation threshold (percent) above which reproducibility deviations are flagged.
pub const DEVIATION_THRESHOLD_PCT: f64 = 15.0;

const MIB: f64 = 1024.0 * 1024.0;
const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

// Accessible, high-contrast color palette per (stack, config).
const COLOR_R_DEFAULT: RGBColor = RGBColor(37, 99, 235); // Blue
const COLOR_M_DEFAULT: RGBColor = RGBColor(13, 148, 136); // Teal
const COLOR_J_TUNED: RGBColor = RGBColor(217, 119, 6); // Amber
const COLOR_J_DEFAULT: RGBColor = RGBColor(220, 38, 38); // Red
const COLOR_FALLBACK: RGBColor = RGBColor(107, 114, 128); // Gray

const COLOR_MISMATCH: RGBColor = RGBColor(147, 51, 234); // Purple
const COLOR_FAIL: RGBColor = RGBColor(185, 28, 28); // Dark red

/// Options controlling `rdl bench report`.
#[derive(Clone, Debug)]
pub struct ReportOptions {
    pub results_dir: PathBuf,
    pub output_dir: PathBuf,
    pub compare_dir: Option<PathBuf>,
    /// Relative Markdown link to `docs/DESIGN.md` from the output README.
    pub design_doc_link: String,
}

impl ReportOptions {
    pub fn new(results_dir: PathBuf, output_dir: PathBuf) -> Self {
        Self {
            results_dir,
            output_dir,
            compare_dir: None,
            design_doc_link: "../docs/DESIGN.md".to_owned(),
        }
    }
}

/// Artifacts produced by [`generate_report`].
#[derive(Clone, Debug)]
pub struct GeneratedReport {
    pub readme_path: PathBuf,
    pub chart_paths: Vec<PathBuf>,
    pub comparison: Option<ComparisonReport>,
}

/// Deserialized subset of `manifest.json` required for report generation.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportManifest {
    pub timestamp_utc: String,
    pub git_commit: String,
    pub git_dirty: Option<bool>,
    pub seed: u64,
    pub sampler: String,
    pub network_comparison: String,
    pub answer_verification: BTreeMap<String, String>,
    pub profile: ReportProfile,
    pub service_limits: BTreeMap<String, BTreeMap<String, ReportServiceLimit>>,
    pub datafusion_runtime: Option<ReportDataFusionRuntime>,
    pub stack_j_timing: Option<ReportStackJTiming>,
    pub seeding_execution: Option<ReportSeedingInfo>,
    pub machine: ReportMachineInfo,
    pub locked_images: BTreeMap<String, String>,
    pub inspected_images: BTreeMap<String, Vec<ReportImageRecord>>,
    pub diagnostics: Vec<ReportDiagnostic>,
    /// `bank` for T29 runs; absent (TPC-H) in older manifests.
    #[serde(default)]
    pub workload: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportProfile {
    pub name: String,
    pub scales: Vec<String>,
    pub warm_rounds: u32,
    pub query_timeout_secs: u64,
    pub idle_wait_secs: u64,
    pub sample_interval_ms: u64,
    pub seed: u64,
    pub limits: ReportLimits,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportLimits {
    pub cpus: f64,
    pub memory_gb: u64,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportServiceLimit {
    pub cpus: f64,
    pub memory_mb: u64,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportDataFusionRuntime {
    pub enforcement: String,
    pub network_mode: String,
    pub runtime_image: String,
    pub rdl_binary_bytes: Option<u64>,
    pub rdl_binary_build_profile: String,
    pub included_in_rm_image_total: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportStackJTiming {
    pub mode: String,
    pub network_mode: String,
    pub driver_and_executor_cores: String,
    pub default_conf: String,
    pub tuned_conf: String,
    pub cloud_tuned_overrides: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportSeedingInfo {
    pub constrained: bool,
    pub r: String,
    pub m: String,
    pub j: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportMachineInfo {
    pub cpu_model: String,
    pub cpu_cores: usize,
    pub memory_bytes: Option<u64>,
    pub os: String,
    pub kernel: String,
    pub arch: String,
    pub docker_version: String,
    pub docker_storage_driver: String,
    pub docker_driver_type: Option<String>,
    pub compose_version: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportImageRecord {
    pub reference: String,
    pub id: Option<String>,
    pub compressed_size_bytes: Option<u64>,
    #[serde(alias = "size_bytes")]
    pub local_store_size_bytes: Option<u64>,
    pub base_reference: Option<String>,
    pub extra_artifacts: Vec<ArtifactSizeRecord>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct ReportDiagnostic {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub round: u32,
    pub query: String,
    pub status: String,
    pub detail: String,
}

/// Deserialized row from `summary.csv`.
#[derive(Clone, Debug, Deserialize)]
pub struct ReportSummaryRow {
    pub stack: String,
    pub config: String,
    pub scale: String,
    pub run_status: String,
    pub cold_start_ms: Option<f64>,
    pub seed_ms: Option<f64>,
    pub container_images_bytes: Option<u64>,
    pub rdl_binary_bytes: Option<u64>,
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

/// Deserialized row from `queries.csv`.
#[derive(Clone, Debug, Deserialize)]
pub struct ReportQueryRow {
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

/// Loaded benchmark results directory (`manifest.json`, `summary.csv`, `queries.csv`).
#[derive(Clone, Debug)]
pub struct LoadedRun {
    pub dir: PathBuf,
    pub manifest: ReportManifest,
    pub summary: Vec<ReportSummaryRow>,
    pub queries: Vec<ReportQueryRow>,
}

/// Canonical `(stack, config)` identifier with stable ordering.
#[derive(Clone, Debug, Eq, PartialEq)]
struct SeriesKey {
    stack: String,
    config: String,
}

impl SeriesKey {
    fn new(stack: impl Into<String>, config: impl Into<String>) -> Self {
        Self {
            stack: stack.into(),
            config: config.into(),
        }
    }

    fn rank(&self) -> (u8, &str, &str) {
        let primary = match (self.stack.as_str(), self.config.as_str()) {
            ("r", "default") => 0,
            ("m", "default") => 1,
            ("j", "tuned") => 2,
            ("j", "default") => 3,
            ("r", _) => 4,
            ("m", _) => 5,
            ("j", _) => 6,
            _ => 7,
        };
        (primary, self.stack.as_str(), self.config.as_str())
    }

    fn label(&self) -> String {
        match (self.stack.as_str(), self.config.as_str()) {
            ("r", "default") => "R (RustFS)".to_owned(),
            ("m", "default") => "M (MinIO)".to_owned(),
            ("j", "tuned") => "J (Spark tuned)".to_owned(),
            ("j", "default") => "J (Spark default)".to_owned(),
            (s, c) => format!("{}/{c}", s.to_ascii_uppercase()),
        }
    }

    #[cfg(test)]
    fn short_label(&self) -> String {
        format!("{}/{}", self.stack, self.config)
    }

    fn color(&self) -> RGBColor {
        match (self.stack.as_str(), self.config.as_str()) {
            ("r", "default") => COLOR_R_DEFAULT,
            ("m", "default") => COLOR_M_DEFAULT,
            ("j", "tuned") => COLOR_J_TUNED,
            ("j", "default") => COLOR_J_DEFAULT,
            _ => COLOR_FALLBACK,
        }
    }

    fn light_color(&self) -> RGBColor {
        let RGBColor(r, g, b) = self.color();
        RGBColor(
            r.saturating_add(((255 - r) as f64 * 0.55) as u8),
            g.saturating_add(((255 - g) as f64 * 0.55) as u8),
            b.saturating_add(((255 - b) as f64 * 0.55) as u8),
        )
    }
}

impl Ord for SeriesKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.rank().cmp(&other.rank())
    }
}

impl PartialOrd for SeriesKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Comparison row for one `(scale, stack, config)` warm round total median.
#[derive(Clone, Debug, PartialEq)]
pub struct WarmRoundComparisonRow {
    pub scale: String,
    pub stack: String,
    pub config: String,
    pub primary_ms: Option<f64>,
    pub rerun_ms: Option<f64>,
    pub delta_ms: Option<f64>,
    pub deviation_pct: Option<f64>,
    pub exceeds_threshold: bool,
}

/// Comparison row for one `(scale, stack, config, query)` warm query median.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryComparisonRow {
    pub scale: String,
    pub stack: String,
    pub config: String,
    pub query: String,
    pub primary_ms: Option<f64>,
    pub rerun_ms: Option<f64>,
    pub delta_ms: Option<f64>,
    pub deviation_pct: Option<f64>,
    pub exceeds_threshold: bool,
}

/// Full reproducibility comparison between a primary run and a rerun.
#[derive(Clone, Debug)]
pub struct ComparisonReport {
    pub primary_timestamp: String,
    pub rerun_timestamp: String,
    pub threshold_pct: f64,
    pub warm_rounds: Vec<WarmRoundComparisonRow>,
    pub queries: Vec<QueryComparisonRow>,
}

impl ComparisonReport {
    pub fn warm_round_exceeding_count(&self) -> usize {
        self.warm_rounds
            .iter()
            .filter(|r| r.exceeds_threshold)
            .count()
    }

    pub fn query_exceeding_count(&self) -> usize {
        self.queries.iter().filter(|r| r.exceeds_threshold).count()
    }
}

/// Load a completed benchmark run directory containing `manifest.json`, `summary.csv`, and `queries.csv`.
pub fn load_run(dir: &Path) -> Result<LoadedRun, BenchError> {
    let manifest_path = dir.join("manifest.json");
    let summary_path = dir.join("summary.csv");
    let queries_path = dir.join("queries.csv");

    let manifest_text = fs::read_to_string(&manifest_path).map_err(|source| BenchError::Io {
        path: manifest_path.clone(),
        source,
    })?;
    let manifest: ReportManifest = serde_json::from_str(&manifest_text)
        .map_err(|e| BenchError::Json(format!("{}: {e}", manifest_path.display())))?;

    let mut summary_rdr = csv::Reader::from_path(&summary_path)
        .map_err(|e| BenchError::Csv(format!("{}: {e}", summary_path.display())))?;
    let mut summary = Vec::new();
    for rec in summary_rdr.deserialize::<ReportSummaryRow>() {
        let row = rec.map_err(|e| BenchError::Csv(format!("{}: {e}", summary_path.display())))?;
        summary.push(row);
    }
    if summary.is_empty() {
        return Err(BenchError::Report(format!(
            "summary.csv in {} contains no rows",
            dir.display()
        )));
    }

    let mut queries_rdr = csv::Reader::from_path(&queries_path)
        .map_err(|e| BenchError::Csv(format!("{}: {e}", queries_path.display())))?;
    let mut queries = Vec::new();
    for rec in queries_rdr.deserialize::<ReportQueryRow>() {
        let row = rec.map_err(|e| BenchError::Csv(format!("{}: {e}", queries_path.display())))?;
        queries.push(row);
    }

    Ok(LoadedRun {
        dir: dir.to_path_buf(),
        manifest,
        summary,
        queries,
    })
}

/// Generate all SVG charts and the Markdown report (`README.md`) into `options.output_dir`.
pub fn generate_report(options: &ReportOptions) -> Result<GeneratedReport, BenchError> {
    if crate::fraud_report::is_fraud_results(&options.results_dir) {
        return crate::fraud_report::generate_fraud_report(options);
    }
    let primary = load_run(&options.results_dir)?;
    let rerun = match &options.compare_dir {
        Some(path) => Some(load_run(path)?),
        None => None,
    };

    let comparison = rerun.as_ref().map(|r| compare_runs(&primary, r));

    let charts_dir = options.output_dir.join("charts");
    fs::create_dir_all(&charts_dir).map_err(|source| BenchError::Io {
        path: charts_dir.clone(),
        source,
    })?;

    let workload = run_workload(&primary);
    let scales = ordered_scales(&primary.summary);
    let series = ordered_series(&primary.summary);

    let mut chart_paths = Vec::new();

    let memory_path = charts_dir.join("memory.svg");
    render_memory_chart(&memory_path, &primary.summary, &scales, &series)?;
    chart_paths.push(memory_path);

    let cold_start_path = charts_dir.join("cold_start.svg");
    render_cold_start_chart(
        &cold_start_path,
        &primary.summary,
        rerun.as_ref().map(|r| r.summary.as_slice()),
        &scales,
        &series,
    )?;
    chart_paths.push(cold_start_path);

    let mut latency_chart_files = Vec::new();
    for scale in &scales {
        let filename = format!(
            "{}_latency_sf{}.svg",
            workload.as_str(),
            sanitize_scale_slug(scale)
        );
        let path = charts_dir.join(&filename);
        render_tpch_latency_chart(&path, scale, &primary.queries, &series, workload)?;
        latency_chart_files.push((scale.clone(), filename));
        chart_paths.push(path);
    }

    let markdown = render_report_markdown(
        &primary,
        comparison.as_ref(),
        &scales,
        &series,
        &latency_chart_files,
        &options.design_doc_link,
    );
    let readme_path = options.output_dir.join("README.md");
    fs::write(&readme_path, markdown).map_err(|source| BenchError::Io {
        path: readme_path.clone(),
        source,
    })?;

    Ok(GeneratedReport {
        readme_path,
        chart_paths,
        comparison,
    })
}

/// Compare warm round total medians and per-query warm medians between two runs,
/// flagging every item whose relative deviation exceeds [`DEVIATION_THRESHOLD_PCT`] (15%).
pub fn compare_runs(primary: &LoadedRun, rerun: &LoadedRun) -> ComparisonReport {
    let primary_workload = run_workload(primary);
    let mut scales_set = BTreeSet::new();
    let mut series_set = BTreeSet::new();

    let mut primary_warm: BTreeMap<(String, SeriesKey), f64> = BTreeMap::new();
    let mut rerun_warm: BTreeMap<(String, SeriesKey), f64> = BTreeMap::new();

    for row in &primary.summary {
        let key = SeriesKey::new(&row.stack, &row.config);
        scales_set.insert(row.scale.clone());
        series_set.insert(key.clone());
        if let Some(ms) = row.warm_round_total_ms_median {
            primary_warm.insert((row.scale.clone(), key), ms);
        }
    }
    for row in &rerun.summary {
        let key = SeriesKey::new(&row.stack, &row.config);
        scales_set.insert(row.scale.clone());
        series_set.insert(key.clone());
        if let Some(ms) = row.warm_round_total_ms_median {
            rerun_warm.insert((row.scale.clone(), key), ms);
        }
    }

    let scales = sort_scale_strings(scales_set.into_iter().collect());
    let series: Vec<SeriesKey> = series_set.into_iter().collect();

    let mut warm_rounds = Vec::new();
    for scale in &scales {
        for sk in &series {
            let p = primary_warm.get(&(scale.clone(), sk.clone())).copied();
            let r = rerun_warm.get(&(scale.clone(), sk.clone())).copied();
            if p.is_none() && r.is_none() {
                continue;
            }
            let (delta_ms, deviation_pct, exceeds_threshold) = compute_deviation(p, r);
            warm_rounds.push(WarmRoundComparisonRow {
                scale: scale.clone(),
                stack: sk.stack.clone(),
                config: sk.config.clone(),
                primary_ms: p,
                rerun_ms: r,
                delta_ms,
                deviation_pct,
                exceeds_threshold,
            });
        }
    }

    let primary_q_meds = warm_query_medians(&primary.queries);
    let rerun_q_meds = warm_query_medians(&rerun.queries);

    let mut queries = Vec::new();
    for scale in &scales {
        for sk in &series {
            for qid in primary_workload.query_ids() {
                let qname = primary_workload.query_name(qid);
                let lookup = (scale.clone(), sk.clone(), qname.clone());
                let p = primary_q_meds.get(&lookup).copied();
                let r = rerun_q_meds.get(&lookup).copied();
                if p.is_none() && r.is_none() {
                    continue;
                }
                let (delta_ms, deviation_pct, exceeds_threshold) = compute_deviation(p, r);
                queries.push(QueryComparisonRow {
                    scale: scale.clone(),
                    stack: sk.stack.clone(),
                    config: sk.config.clone(),
                    query: qname,
                    primary_ms: p,
                    rerun_ms: r,
                    delta_ms,
                    deviation_pct,
                    exceeds_threshold,
                });
            }
        }
    }

    ComparisonReport {
        primary_timestamp: primary.manifest.timestamp_utc.clone(),
        rerun_timestamp: rerun.manifest.timestamp_utc.clone(),
        threshold_pct: DEVIATION_THRESHOLD_PCT,
        warm_rounds,
        queries,
    }
}

/// Format a [`ComparisonReport`] as a Markdown deviation table suitable for stdout or README embedding.
pub fn format_comparison_markdown(report: &ComparisonReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Primary run: `{}` vs Rerun: `{}` (threshold: ±{:.0}%)",
        report.primary_timestamp, report.rerun_timestamp, report.threshold_pct
    );
    let _ = writeln!(
        out,
        "Warm round medians exceeding ±{:.0}%: **{}/{}** | Single-query medians exceeding ±{:.0}%: **{}/{}**\n",
        report.threshold_pct,
        report.warm_round_exceeding_count(),
        report.warm_rounds.len(),
        report.threshold_pct,
        report.query_exceeding_count(),
        report.queries.len(),
    );

    out.push_str("### Warm Round Total Median Deviation\n\n");
    out.push_str(
        "| Scale | Stack | Config | Primary (s) | Rerun (s) | Delta (s) | Deviation (%) | Status |\n",
    );
    out.push_str("| --- | --- | --- | ---: | ---: | ---: | ---: | --- |\n");
    for row in &report.warm_rounds {
        let status = if row.exceeds_threshold {
            "**> 15%**"
        } else if row.primary_ms.is_none() || row.rerun_ms.is_none() {
            "MISSING"
        } else {
            "OK"
        };
        let _ = writeln!(
            out,
            "| SF{} | {} | {} | {} | {} | {} | {} | {} |",
            row.scale,
            row.stack,
            row.config,
            fmt_opt_secs(row.primary_ms),
            fmt_opt_secs(row.rerun_ms),
            fmt_opt_signed_secs(row.delta_ms),
            fmt_opt_signed_pct(row.deviation_pct),
            status,
        );
    }

    out.push_str("\n### Per-Query Warm Median Deviation (ms)\n\n");
    out.push_str(
        "| Scale | Stack | Config | Query | Primary (ms) | Rerun (ms) | Delta (ms) | Deviation (%) | Status |\n",
    );
    out.push_str("| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- |\n");
    for row in &report.queries {
        let status = if row.exceeds_threshold {
            "**> 15%**"
        } else if row.primary_ms.is_none() || row.rerun_ms.is_none() {
            "MISSING"
        } else {
            "OK"
        };
        let _ = writeln!(
            out,
            "| SF{} | {} | {} | {} | {} | {} | {} | {} | {} |",
            row.scale,
            row.stack,
            row.config,
            row.query,
            fmt_opt_f64_1(row.primary_ms),
            fmt_opt_f64_1(row.rerun_ms),
            fmt_opt_signed_f64_1(row.delta_ms),
            fmt_opt_signed_pct(row.deviation_pct),
            status,
        );
    }

    out
}

fn compute_deviation(primary: Option<f64>, rerun: Option<f64>) -> (Option<f64>, Option<f64>, bool) {
    match (primary, rerun) {
        (Some(p), Some(r)) if p.is_finite() && r.is_finite() => {
            let delta = r - p;
            if p.abs() > f64::EPSILON {
                let pct = (delta / p) * 100.0;
                (Some(delta), Some(pct), pct.abs() > DEVIATION_THRESHOLD_PCT)
            } else if delta.abs() <= f64::EPSILON {
                (Some(0.0), Some(0.0), false)
            } else {
                (Some(delta), None, true)
            }
        }
        _ => (None, None, false),
    }
}

fn warm_query_medians(rows: &[ReportQueryRow]) -> BTreeMap<(String, SeriesKey, String), f64> {
    let mut grouped: BTreeMap<(String, SeriesKey, String), Vec<f64>> = BTreeMap::new();
    for r in rows {
        if r.round == 0 || !is_tpch_query(&r.query) || r.status != "MATCH" {
            continue;
        }
        if let Some(exec_ms) = r.exec_ms
            && exec_ms.is_finite()
        {
            grouped
                .entry((
                    r.scale.clone(),
                    SeriesKey::new(&r.stack, &r.config),
                    r.query.clone(),
                ))
                .or_default()
                .push(exec_ms);
        }
    }
    grouped
        .into_iter()
        .filter_map(|(k, vals)| Stats::from_values(&vals).map(|s| (k, s.median)))
        .collect()
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
struct BankQueryCsvRow {
    stack: String,
    config: String,
    scale: String,
    day: String,
    round: u32,
    query: String,
    status: String,
    wall_ms: Option<f64>,
    peak_mem_delta_bytes: Option<f64>,
    cpu_secs: Option<f64>,
    spilled_bytes: Option<u64>,
    memory_spilled_bytes: Option<u64>,
    joins: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
struct BankJobCsvRow {
    stack: String,
    config: String,
    scale: String,
    day: String,
    round: u32,
    job_wall_ms: Option<f64>,
    match_count: usize,
    mismatch_count: usize,
    fail_count: usize,
    peak_mem_bytes: Option<f64>,
    cpu_secs: Option<f64>,
    append_ms: Option<f64>,
    register_ms: Option<f64>,
    /// `OK` / `FAIL` (T38 and later); absent in older results.
    status: Option<String>,
}

impl BankJobCsvRow {
    /// A complete job: every planned query ran and matched. Older results without a status
    /// column count as complete only with all 12 queries matching.
    fn complete(&self) -> bool {
        match self.status.as_deref() {
            Some(s) if !s.is_empty() => s == crate::bank::JOB_OK,
            _ => {
                self.fail_count == 0
                    && self.mismatch_count == 0
                    && self.match_count == crate::bank::BANK_QUERIES.len()
            }
        }
    }
}

fn read_csv_rows<T: for<'de> Deserialize<'de>>(path: &Path) -> Vec<T> {
    csv::Reader::from_path(path)
        .map(|mut rdr| rdr.deserialize().filter_map(Result::ok).collect())
        .unwrap_or_default()
}

fn median(values: impl Iterator<Item = f64>) -> Option<f64> {
    let v: Vec<f64> = values.collect();
    Stats::from_values(&v).map(|s| s.median)
}

/// Bank-only report tables built from `bank_jobs.csv` and `bank_queries.csv`.
fn render_bank_tables(out: &mut String, run: &LoadedRun) {
    let jobs: Vec<BankJobCsvRow> = read_csv_rows(&run.dir.join("bank_jobs.csv"));
    let queries: Vec<BankQueryCsvRow> = read_csv_rows(&run.dir.join("bank_queries.csv"));
    if jobs.is_empty() && queries.is_empty() {
        return;
    }
    let mut series: BTreeSet<(String, SeriesKey)> = BTreeSet::new();
    for j in &jobs {
        series.insert((j.scale.clone(), SeriesKey::new(&j.stack, &j.config)));
    }
    let secs =
        |v: Option<f64>| v.map_or_else(|| "-".to_owned(), |ms| format!("{:.2}", ms / 1_000.0));
    let mib = |v: Option<f64>| v.map_or_else(|| "-".to_owned(), |b| format!("{:.1}", b / MIB));

    out.push_str("## Bank Daily P&L Job\n\n");
    out.push_str("Job = P1..P12 in order. Job time runs from the first query's start to the last query's end (failed queries and worker restarts included); only complete jobs (every query ran and matched) count as job times, an incomplete job shows FAIL. Memory is the peak of the summed container memory during the job; CPU is cgroup CPU seconds.\n\n");
    out.push_str("| SF | Stack/Config | Cold job (s) | Warm job median (s) | Warm peak mem (MiB) | Warm CPU median (s) | Day-91 append (s) | J register (s) | Day-91 job (s) | Complete jobs | MATCH/MISMATCH/FAIL (all jobs) |\n");
    out.push_str("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n");
    for (scale, sk) in &series {
        let mine: Vec<&BankJobCsvRow> = jobs
            .iter()
            .filter(|j| &j.scale == scale && j.stack == sk.stack && j.config == sk.config)
            .collect();
        let base = |round_pred: fn(u32) -> bool| {
            mine.iter()
                .filter(move |j| j.day == "base" && round_pred(j.round))
                .copied()
                .collect::<Vec<_>>()
        };
        let cold = base(|r| r == 0);
        let warm_all = base(|r| r > 0);
        let warm: Vec<&BankJobCsvRow> = warm_all.iter().copied().filter(|j| j.complete()).collect();
        let complete = mine.iter().filter(|j| j.complete()).count();
        let job_secs = |rows: &[&BankJobCsvRow]| match rows.first() {
            Some(j) if j.complete() => secs(j.job_wall_ms),
            Some(_) => "FAIL".to_owned(),
            None => "-".to_owned(),
        };
        let warm_secs = if warm.is_empty() && !warm_all.is_empty() {
            "FAIL".to_owned()
        } else {
            secs(median(warm.iter().filter_map(|j| j.job_wall_ms)))
        };
        let incr: Vec<&BankJobCsvRow> = mine
            .iter()
            .filter(|j| j.day == "incremental")
            .copied()
            .collect();
        let (m, mm, f) = mine.iter().fold((0, 0, 0), |acc, j| {
            (
                acc.0 + j.match_count,
                acc.1 + j.mismatch_count,
                acc.2 + j.fail_count,
            )
        });
        let _ = writeln!(
            out,
            "| {scale} | {} | {} | {} | {} | {} | {} | {} | {} | {complete}/{} | {m}/{mm}/{f} |",
            sk.label(),
            job_secs(&cold),
            warm_secs,
            mib(warm
                .iter()
                .filter_map(|j| j.peak_mem_bytes)
                .reduce(f64::max)),
            median(warm.iter().filter_map(|j| j.cpu_secs))
                .map_or_else(|| "-".to_owned(), |v| format!("{v:.1}")),
            secs(incr.first().and_then(|j| j.append_ms)),
            secs(incr.first().and_then(|j| j.register_ms)),
            job_secs(&incr),
            mine.len(),
        );
    }
    out.push('\n');

    out.push_str("### Per-Query Resources (warm rounds, base day; join-heavy steps first)\n\n");
    out.push_str("Wall/peak/CPU are medians over warm rounds; peak = max summed container memory during the query minus the level right before it. Spill = max over warm rounds (DataFusion `spilled_bytes`, Spark `Disk Bytes Spilled`). Joins = operators in the executed (final) plan of the first warm round.\n\n");
    out.push_str("| Query | SF | Stack/Config | Status (warm) | Wall (s) | Peak Δ (MiB) | CPU (s) | Spilled to disk (MiB) | Join operators |\n");
    out.push_str("| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- |\n");
    for qid in crate::bank::BANK_REPORT_ORDER {
        let name = format!("p{qid:02}");
        for (scale, sk) in &series {
            let rows: Vec<&BankQueryCsvRow> = queries
                .iter()
                .filter(|q| {
                    q.query == name
                        && &q.scale == scale
                        && q.stack == sk.stack
                        && q.config == sk.config
                        && q.day == "base"
                        && q.round > 0
                })
                .collect();
            if rows.is_empty() {
                continue;
            }
            let statuses: BTreeSet<&str> = rows.iter().map(|r| r.status.as_str()).collect();
            let spill = rows
                .iter()
                .filter_map(|r| r.spilled_bytes)
                .max()
                .map(|b| b as f64);
            let joins = rows
                .iter()
                .map(|r| r.joins.as_str())
                .find(|j| !j.is_empty())
                .unwrap_or("-");
            let _ = writeln!(
                out,
                "| P{qid} | {scale} | {} | {} | {} | {} | {} | {} | {} |",
                sk.label(),
                statuses.into_iter().collect::<Vec<_>>().join(","),
                secs(median(rows.iter().filter_map(|r| r.wall_ms))),
                mib(median(rows.iter().filter_map(|r| r.peak_mem_delta_bytes))),
                median(rows.iter().filter_map(|r| r.cpu_secs))
                    .map_or_else(|| "-".to_owned(), |v| format!("{v:.1}")),
                mib(spill),
                joins.replace('|', "/"),
            );
        }
    }
    out.push('\n');
}

/// Workload recorded in a run's manifest (TPC-H when absent).
fn run_workload(run: &LoadedRun) -> Workload {
    run.manifest.workload.parse().unwrap_or(Workload::Tpch)
}

fn is_tpch_query(name: &str) -> bool {
    name.len() == 3
        && (name.starts_with('q') || name.starts_with('p'))
        && name[1..].bytes().all(|b| b.is_ascii_digit())
}

fn ordered_scales(rows: &[ReportSummaryRow]) -> Vec<String> {
    let unique: BTreeSet<String> = rows.iter().map(|r| r.scale.clone()).collect();
    sort_scale_strings(unique.into_iter().collect())
}

fn sort_scale_strings(mut scales: Vec<String>) -> Vec<String> {
    scales.sort_by(|a, b| {
        let fa = a.parse::<f64>().unwrap_or(f64::INFINITY);
        let fb = b.parse::<f64>().unwrap_or(f64::INFINITY);
        fa.total_cmp(&fb).then_with(|| a.cmp(b))
    });
    scales
}

fn ordered_series(rows: &[ReportSummaryRow]) -> Vec<SeriesKey> {
    let unique: BTreeSet<SeriesKey> = rows
        .iter()
        .map(|r| SeriesKey::new(&r.stack, &r.config))
        .collect();
    unique.into_iter().collect()
}

fn sanitize_scale_slug(scale: &str) -> String {
    scale.replace('.', "_")
}

fn map_plot_err(err: impl std::fmt::Display) -> BenchError {
    BenchError::Report(format!("SVG rendering failed: {err}"))
}

fn font_sans(size: i32) -> FontDesc<'static> {
    FontDesc::new(FontFamily::SansSerif, size as f64, FontStyle::Normal)
}

fn font_sans_bold(size: i32) -> FontDesc<'static> {
    FontDesc::new(FontFamily::SansSerif, size as f64, FontStyle::Bold)
}

// ---------- Chart 1: Memory (Idle vs Peak, grouped by scale) ----------

fn render_memory_chart(
    path: &Path,
    summary: &[ReportSummaryRow],
    scales: &[String],
    series: &[SeriesKey],
) -> Result<(), BenchError> {
    if scales.is_empty() || series.is_empty() {
        return Err(BenchError::Report(
            "cannot render memory chart without scales or stacks".into(),
        ));
    }

    let mut idle_map: BTreeMap<(String, SeriesKey), f64> = BTreeMap::new();
    let mut peak_map: BTreeMap<(String, SeriesKey), f64> = BTreeMap::new();
    let mut max_mib = 100.0f64;

    for row in summary {
        let sk = SeriesKey::new(&row.stack, &row.config);
        if let Some(b) = row.idle_mem_bytes_median {
            let mib = b / MIB;
            max_mib = max_mib.max(mib);
            idle_map.insert((row.scale.clone(), sk.clone()), mib);
        }
        if let Some(b) = row.peak_mem_bytes_median {
            let mib = b / MIB;
            max_mib = max_mib.max(mib);
            peak_map.insert((row.scale.clone(), sk), mib);
        }
    }

    let y_max = nice_linear_ceiling(max_mib * 1.18);
    let width = (960u32).max((scales.len() as u32) * 440 + 180);
    let height = 520u32;

    let root = SVGBackend::new(path, (width, height)).into_drawing_area();
    root.fill(&WHITE).map_err(map_plot_err)?;

    let mut chart = ChartBuilder::on(&root)
        .caption(
            "Idle and Peak Memory by Stack and Scale (Light = Idle, Solid = Peak)",
            font_sans_bold(20).color(&BLACK),
        )
        .margin(20)
        .margin_top(24)
        .margin_bottom(24)
        .x_label_area_size(48)
        .y_label_area_size(76)
        .build_cartesian_2d(0.0..(scales.len() as f64), 0.0..y_max)
        .map_err(map_plot_err)?;

    chart
        .configure_mesh()
        .disable_x_mesh()
        .y_desc("Memory (MiB)")
        .x_desc("TPC-H Scale")
        .x_labels(scales.len() * 2 + 1)
        .x_label_formatter(&|x| {
            let frac = x - x.floor();
            if (frac - 0.5).abs() < 0.05 {
                let idx = x.floor() as usize;
                scales
                    .get(idx)
                    .map(|s| format!("SF{s}"))
                    .unwrap_or_default()
            } else {
                String::new()
            }
        })
        .y_label_formatter(&|y| format!("{y:.0}"))
        .axis_desc_style(font_sans(15).color(&BLACK))
        .label_style(font_sans(13).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    let n_series = series.len() as f64;
    let group_span = 0.78;
    let group_pad = (1.0 - group_span) / 2.0;
    let series_slot = group_span / n_series;
    let bar_w = series_slot * 0.40;
    let inner_gap = series_slot * 0.06;

    for (s_idx, sk) in series.iter().enumerate() {
        let color = sk.color();
        let light = sk.light_color();

        let mut bars = Vec::new();
        let mut labels = Vec::new();

        for (sc_idx, scale) in scales.iter().enumerate() {
            let base_x = sc_idx as f64 + group_pad + (s_idx as f64) * series_slot;
            let idle_x0 = base_x + inner_gap;
            let idle_x1 = idle_x0 + bar_w;
            let peak_x0 = idle_x1 + inner_gap * 0.5;
            let peak_x1 = peak_x0 + bar_w;

            if let Some(&idle_mib) = idle_map.get(&(scale.clone(), sk.clone())) {
                bars.push(Rectangle::new(
                    [(idle_x0, 0.0), (idle_x1, idle_mib)],
                    light.filled(),
                ));
                bars.push(Rectangle::new(
                    [(idle_x0, 0.0), (idle_x1, idle_mib)],
                    color.stroke_width(1),
                ));
                labels.push((
                    (idle_x0 + idle_x1) / 2.0,
                    idle_mib,
                    format!("{idle_mib:.0}"),
                ));
            }
            if let Some(&peak_mib) = peak_map.get(&(scale.clone(), sk.clone())) {
                bars.push(Rectangle::new(
                    [(peak_x0, 0.0), (peak_x1, peak_mib)],
                    color.filled(),
                ));
                labels.push((
                    (peak_x0 + peak_x1) / 2.0,
                    peak_mib,
                    format!("{peak_mib:.0}"),
                ));
            }
        }

        chart
            .draw_series(bars)
            .map_err(map_plot_err)?
            .label(sk.label())
            .legend(move |(x, y)| Rectangle::new([(x, y - 6), (x + 14, y + 6)], color.filled()));

        chart
            .draw_series(labels.into_iter().map(|(x, y, txt)| {
                Text::new(
                    txt,
                    (x, y + y_max * 0.015),
                    font_sans(11).color(&RGBColor(31, 41, 55)),
                )
            }))
            .map_err(map_plot_err)?;
    }

    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.9))
        .border_style(RGBColor(209, 213, 219))
        .label_font(font_sans(13).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    root.present().map_err(map_plot_err)?;
    Ok(())
}

// ---------- Chart 2: Cold Start Time with Min–Max Error Bars ----------

fn render_cold_start_chart(
    path: &Path,
    primary_summary: &[ReportSummaryRow],
    rerun_summary: Option<&[ReportSummaryRow]>,
    scales: &[String],
    series: &[SeriesKey],
) -> Result<(), BenchError> {
    if scales.is_empty() || series.is_empty() {
        return Err(BenchError::Report(
            "cannot render cold start chart without scales or stacks".into(),
        ));
    }

    let mut samples: BTreeMap<(String, SeriesKey), Vec<f64>> = BTreeMap::new();
    for row in primary_summary {
        if let Some(ms) = row.cold_start_ms
            && ms.is_finite()
        {
            samples
                .entry((row.scale.clone(), SeriesKey::new(&row.stack, &row.config)))
                .or_default()
                .push(ms / 1000.0);
        }
    }
    if let Some(rerun_rows) = rerun_summary {
        for row in rerun_rows {
            if let Some(ms) = row.cold_start_ms
                && ms.is_finite()
            {
                samples
                    .entry((row.scale.clone(), SeriesKey::new(&row.stack, &row.config)))
                    .or_default()
                    .push(ms / 1000.0);
            }
        }
    }

    let mut stats_map: BTreeMap<(String, SeriesKey), Stats> = BTreeMap::new();
    let mut max_secs = 10.0f64;
    for (k, vals) in samples {
        if let Some(st) = Stats::from_values(&vals) {
            max_secs = max_secs.max(st.max);
            stats_map.insert(k, st);
        }
    }

    let y_max = nice_linear_ceiling(max_secs * 1.18);
    let width = (920u32).max((scales.len() as u32) * 380 + 180);
    let height = 480u32;

    let root = SVGBackend::new(path, (width, height)).into_drawing_area();
    root.fill(&WHITE).map_err(map_plot_err)?;

    let mut chart = ChartBuilder::on(&root)
        .caption(
            "Cold Start Time by Stack and Scale (Bars = Median, Whiskers = Min–Max)",
            font_sans_bold(20).color(&BLACK),
        )
        .margin(20)
        .margin_top(24)
        .margin_bottom(24)
        .x_label_area_size(48)
        .y_label_area_size(72)
        .build_cartesian_2d(0.0..(scales.len() as f64), 0.0..y_max)
        .map_err(map_plot_err)?;

    chart
        .configure_mesh()
        .disable_x_mesh()
        .y_desc("Cold Start (s)")
        .x_desc("TPC-H Scale")
        .x_labels(scales.len() * 2 + 1)
        .x_label_formatter(&|x| {
            let frac = x - x.floor();
            if (frac - 0.5).abs() < 0.05 {
                let idx = x.floor() as usize;
                scales
                    .get(idx)
                    .map(|s| format!("SF{s}"))
                    .unwrap_or_default()
            } else {
                String::new()
            }
        })
        .y_label_formatter(&|y| format!("{y:.0}"))
        .axis_desc_style(font_sans(15).color(&BLACK))
        .label_style(font_sans(13).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    let n_series = series.len() as f64;
    let group_span = 0.72;
    let group_pad = (1.0 - group_span) / 2.0;
    let slot = group_span / n_series;
    let bar_w = slot * 0.72;

    for (s_idx, sk) in series.iter().enumerate() {
        let color = sk.color();
        let mut bars = Vec::new();
        let mut err_bars = Vec::new();
        let mut labels = Vec::new();

        for (sc_idx, scale) in scales.iter().enumerate() {
            let Some(st) = stats_map.get(&(scale.clone(), sk.clone())) else {
                continue;
            };
            let x0 = sc_idx as f64 + group_pad + (s_idx as f64) * slot + (slot - bar_w) / 2.0;
            let x1 = x0 + bar_w;
            let x_mid = (x0 + x1) / 2.0;

            bars.push(Rectangle::new([(x0, 0.0), (x1, st.median)], color.filled()));
            err_bars.push(ErrorBar::new_vertical(
                x_mid,
                st.min,
                st.median,
                st.max,
                BLACK.stroke_width(2),
                8,
            ));
            labels.push((x_mid, st.max + y_max * 0.02, format!("{:.1}s", st.median)));
        }

        chart
            .draw_series(bars)
            .map_err(map_plot_err)?
            .label(sk.label())
            .legend(move |(x, y)| Rectangle::new([(x, y - 6), (x + 14, y + 6)], color.filled()));

        chart.draw_series(err_bars).map_err(map_plot_err)?;
        chart
            .draw_series(labels.into_iter().map(|(x, y, txt)| {
                Text::new(txt, (x, y), font_sans(12).color(&RGBColor(31, 41, 55)))
            }))
            .map_err(map_plot_err)?;
    }

    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.9))
        .border_style(RGBColor(209, 213, 219))
        .label_font(font_sans(13).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    root.present().map_err(map_plot_err)?;
    Ok(())
}

// ---------- Chart 3: Per-Query TPC-H Warm Median Latency (Log Y-Axis + MISMATCH/FAIL) ----------

#[derive(Clone, Debug, Default)]
struct QueryCellStats {
    warm_median_ms: Option<f64>,
    mismatch_count: usize,
    fail_count: usize,
}

fn render_tpch_latency_chart(
    path: &Path,
    scale: &str,
    queries: &[ReportQueryRow],
    series: &[SeriesKey],
    workload: Workload,
) -> Result<(), BenchError> {
    if series.is_empty() {
        return Err(BenchError::Report(
            "cannot render TPC-H latency chart without stacks".into(),
        ));
    }

    let n_queries = workload.query_count();
    let title = workload.title();
    let x_desc = match workload {
        Workload::Tpch => "TPC-H Query",
        Workload::Bank => "Bank P&L Job Step",
    };
    let mut warm_execs: BTreeMap<(usize, SeriesKey), Vec<f64>> = BTreeMap::new();
    let mut cell_issues: BTreeMap<(usize, SeriesKey), (usize, usize)> = BTreeMap::new();

    for r in queries {
        if r.scale != scale {
            continue;
        }
        let Some(qid) = workload.parse_query_name(&r.query).map(usize::from) else {
            continue;
        };
        if !(1..=n_queries).contains(&qid) {
            continue;
        }
        let sk = SeriesKey::new(&r.stack, &r.config);
        match r.status.as_str() {
            "MATCH" => {
                if r.round >= 1
                    && let Some(ms) = r.exec_ms
                    && ms.is_finite()
                    && ms > 0.0
                {
                    warm_execs.entry((qid, sk)).or_default().push(ms);
                }
            }
            "MISMATCH" => {
                cell_issues.entry((qid, sk)).or_default().0 += 1;
            }
            _ => {
                cell_issues.entry((qid, sk)).or_default().1 += 1;
            }
        }
    }

    let mut cells: BTreeMap<(usize, SeriesKey), QueryCellStats> = BTreeMap::new();
    let mut min_ms = f64::INFINITY;
    let mut max_ms = 100.0f64;
    let mut total_mismatches = 0usize;
    let mut total_fails = 0usize;

    for qid in 1..=n_queries {
        for sk in series {
            let key = (qid, sk.clone());
            let median = warm_execs
                .get(&key)
                .and_then(|v| Stats::from_values(v))
                .map(|s| s.median);
            let (mm, fl) = cell_issues.get(&key).copied().unwrap_or((0, 0));
            total_mismatches += mm;
            total_fails += fl;
            if let Some(m) = median {
                min_ms = min_ms.min(m);
                max_ms = max_ms.max(m);
            }
            cells.insert(
                key,
                QueryCellStats {
                    warm_median_ms: median,
                    mismatch_count: mm,
                    fail_count: fl,
                },
            );
        }
    }

    let y_min = if min_ms.is_finite() && min_ms > 0.0 {
        10f64.powf((min_ms * 0.5).log10().floor()).clamp(1.0, 100.0)
    } else {
        10.0
    };
    let y_max = 10f64.powf((max_ms * 2.2).log10().ceil()).max(y_min * 100.0);

    let width = 1480u32;
    let height = 640u32;

    let root = SVGBackend::new(path, (width, height)).into_drawing_area();
    root.fill(&WHITE).map_err(map_plot_err)?;

    let title = if total_mismatches > 0 || total_fails > 0 {
        format!(
            "{title} SF{scale} Warm Query Median Latency (Log Scale; MISMATCH={total_mismatches}, FAIL={total_fails})"
        )
    } else {
        format!("{title} SF{scale} Warm Query Median Latency (Log Scale)")
    };

    let mut chart = ChartBuilder::on(&root)
        .caption(title, font_sans_bold(20).color(&BLACK))
        .margin(20)
        .margin_top(24)
        .margin_bottom(24)
        .x_label_area_size(48)
        .y_label_area_size(84)
        .build_cartesian_2d(0.0..n_queries as f64, (y_min..y_max).log_scale())
        .map_err(map_plot_err)?;

    chart
        .configure_mesh()
        .disable_x_mesh()
        .y_desc("Warm Median Exec Latency (ms, log scale)")
        .x_desc(x_desc)
        .x_labels(45)
        .x_label_formatter(&|x| {
            let frac = x - x.floor();
            if (frac - 0.5).abs() < 0.05 {
                let qid = x.floor() as usize + 1;
                if (1..=n_queries).contains(&qid) {
                    workload.query_label(qid as u8)
                } else {
                    String::new()
                }
            } else {
                String::new()
            }
        })
        .y_label_formatter(&|y| {
            if *y >= 1000.0 {
                format!("{:.0}", y)
            } else {
                format!("{y:.0}")
            }
        })
        .axis_desc_style(font_sans(15).color(&BLACK))
        .label_style(font_sans(12).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    let n_series = series.len() as f64;
    let group_span = 0.82;
    let group_pad = (1.0 - group_span) / 2.0;
    let slot = group_span / n_series;
    let bar_w = slot * 0.84;

    let mut annotations: Vec<(f64, f64, String, RGBColor)> = Vec::new();
    let mut issue_markers: Vec<(f64, f64, RGBColor)> = Vec::new();

    for (s_idx, sk) in series.iter().enumerate() {
        let color = sk.color();
        let mut bars = Vec::new();

        for qid in 1..=n_queries {
            let Some(cell) = cells.get(&(qid, sk.clone())) else {
                continue;
            };
            let x0 = (qid - 1) as f64 + group_pad + (s_idx as f64) * slot + (slot - bar_w) / 2.0;
            let x1 = x0 + bar_w;
            let x_mid = (x0 + x1) / 2.0;

            if let Some(ms) = cell.warm_median_ms {
                let clamped = ms.max(y_min * 1.05);
                bars.push(Rectangle::new([(x0, y_min), (x1, clamped)], color.filled()));
                if cell.fail_count > 0 {
                    let y_badge = (clamped * 1.35).min(y_max * 0.85);
                    issue_markers.push((x_mid, clamped, COLOR_FAIL));
                    annotations.push((x_mid, y_badge, "FAIL".to_owned(), COLOR_FAIL));
                } else if cell.mismatch_count > 0 {
                    let y_badge = (clamped * 1.35).min(y_max * 0.85);
                    issue_markers.push((x_mid, clamped, COLOR_MISMATCH));
                    annotations.push((x_mid, y_badge, "MISMATCH".to_owned(), COLOR_MISMATCH));
                }
            } else if cell.fail_count > 0 {
                let stub = y_min * 2.5;
                bars.push(Rectangle::new(
                    [(x0, y_min), (x1, stub)],
                    COLOR_FAIL.mix(0.25).filled(),
                ));
                bars.push(Rectangle::new(
                    [(x0, y_min), (x1, stub)],
                    COLOR_FAIL.stroke_width(2),
                ));
                issue_markers.push((x_mid, stub, COLOR_FAIL));
                annotations.push((x_mid, stub * 1.45, "FAIL".to_owned(), COLOR_FAIL));
            } else if cell.mismatch_count > 0 {
                let stub = y_min * 2.5;
                bars.push(Rectangle::new(
                    [(x0, y_min), (x1, stub)],
                    COLOR_MISMATCH.mix(0.25).filled(),
                ));
                bars.push(Rectangle::new(
                    [(x0, y_min), (x1, stub)],
                    COLOR_MISMATCH.stroke_width(2),
                ));
                issue_markers.push((x_mid, stub, COLOR_MISMATCH));
                annotations.push((x_mid, stub * 1.45, "MISMATCH".to_owned(), COLOR_MISMATCH));
            }
        }

        chart
            .draw_series(bars)
            .map_err(map_plot_err)?
            .label(sk.label())
            .legend(move |(x, y)| Rectangle::new([(x, y - 6), (x + 14, y + 6)], color.filled()));
    }

    if !issue_markers.is_empty() {
        chart
            .draw_series(
                issue_markers
                    .into_iter()
                    .map(|(x, y, c)| Cross::new((x, y), 5, c.stroke_width(2))),
            )
            .map_err(map_plot_err)?;
    }

    if !annotations.is_empty() {
        chart
            .draw_series(
                annotations
                    .into_iter()
                    .map(|(x, y, txt, c)| Text::new(txt, (x, y), font_sans_bold(10).color(&c))),
            )
            .map_err(map_plot_err)?;
    }

    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .background_style(WHITE.mix(0.92))
        .border_style(RGBColor(209, 213, 219))
        .label_font(font_sans(13).color(&BLACK))
        .draw()
        .map_err(map_plot_err)?;

    root.present().map_err(map_plot_err)?;
    Ok(())
}

fn nice_linear_ceiling(val: f64) -> f64 {
    if !val.is_finite() || val <= 0.0 {
        return 10.0;
    }
    let exp = val.log10().floor();
    let mag = 10f64.powf(exp);
    let norm = val / mag;
    let step = if norm <= 1.2 {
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

// ---------- Markdown README Rendering ----------

fn render_report_markdown(
    run: &LoadedRun,
    comparison: Option<&ComparisonReport>,
    scales: &[String],
    series: &[SeriesKey],
    latency_charts: &[(String, String)],
    design_doc_link: &str,
) -> String {
    let m = &run.manifest;
    let mut out = String::new();

    let profile_label = if m.profile.name.is_empty() {
        "benchmark"
    } else {
        m.profile.name.as_str()
    };
    let scales_list = scales
        .iter()
        .map(|s| format!("SF{s}"))
        .collect::<Vec<_>>()
        .join(", ");

    let _ = writeln!(out, "# rustdatalake Benchmark Results ({profile_label})\n");
    if profile_label == "local" {
        out.push_str(
            "> Note: Generated from a `local` profile run. Local results are for internal verification and are not official published cloud results.\n\n",
        );
    }

    let short_commit = if m.git_commit.len() > 12 {
        &m.git_commit[..12]
    } else {
        &m.git_commit
    };
    let _ = writeln!(out, "- **Run timestamp (UTC):** `{}`", m.timestamp_utc);
    let _ = writeln!(
        out,
        "- **Git commit:** `{short_commit}` (dirty: `{}`)",
        m.git_dirty
            .map_or_else(|| "unknown".to_owned(), |d| d.to_string())
    );
    let _ = writeln!(
        out,
        "- **Profile:** `{profile_label}` (scales: {scales_list})"
    );
    let _ = writeln!(
        out,
        "- **Seed:** `{}` | **Sampler:** `{}` | **Warm rounds:** {}\n",
        m.seed, m.sampler, m.profile.warm_rounds
    );

    // 1. Machine Specification
    out.push_str("## Machine Specification\n\n");
    out.push_str("| Field | Value |\n| --- | --- |\n");
    let _ = writeln!(out, "| CPU | {} |", m.machine.cpu_model);
    let _ = writeln!(out, "| CPU cores | {} |", m.machine.cpu_cores);
    let mem_str = m.machine.memory_bytes.map_or_else(
        || "unknown".to_owned(),
        |b| format!("{:.2} GiB", b as f64 / GIB),
    );
    let _ = writeln!(out, "| Memory | {mem_str} |");
    let _ = writeln!(out, "| OS | {} |", m.machine.os);
    let _ = writeln!(out, "| Kernel | {} |", m.machine.kernel);
    let _ = writeln!(out, "| Architecture | {} |", m.machine.arch);
    let _ = writeln!(out, "| Docker | {} |", m.machine.docker_version);
    if !m.machine.docker_storage_driver.is_empty() {
        let driver_desc = match m.machine.docker_driver_type.as_deref() {
            Some(dt) if !dt.is_empty() => format!("{} ({dt})", m.machine.docker_storage_driver),
            _ => m.machine.docker_storage_driver.clone(),
        };
        let _ = writeln!(out, "| Docker storage driver | {driver_desc} |");
    }
    let _ = writeln!(out, "| Docker Compose | {} |\n", m.machine.compose_version);

    // 2. Methodology Summary
    out.push_str("## Methodology\n\n");
    let _ = writeln!(
        out,
        "Full benchmark rules, stack definitions, and fairness constraints are documented in [DESIGN.md]({design_doc_link}).\n"
    );
    out.push_str("- **Stacks compared:**\n");
    out.push_str("  - **R (all-Rust):** RustFS + Lakekeeper + Postgres + DataFusion (`rdl-sql`)\n");
    out.push_str("  - **M (ablation):** MinIO + Lakekeeper + Postgres + DataFusion (`rdl-sql`)\n");
    out.push_str("  - **J (JVM baseline):** MinIO + Hive Metastore + Postgres + Spark SQL + Iceberg (both `default` and `tuned` configurations)\n");
    let _ = writeln!(
        out,
        "- **Rounds:** 1 cold round + {} warm rounds per stack/config/scale in deterministic pseudo-random order (seed `{}`). No outlier trimming; medians and min–max ranges are reported as observed.",
        m.profile.warm_rounds, m.seed
    );
    let _ = writeln!(
        out,
        "- **Idle measurement:** {} s idle settle period after seeding, sampling cgroup memory every {} ms.",
        m.profile.idle_wait_secs, m.profile.sample_interval_ms
    );
    let _ = writeln!(
        out,
        "- **Correctness:** every query result is compared row-by-row against reference answers (numeric tolerance `1e-6`). `MISMATCH` and `FAIL` rows are excluded from latency medians and counted explicitly."
    );
    if !m.network_comparison.is_empty() {
        let _ = writeln!(out, "- **Network note:** {}", m.network_comparison);
    }
    let _ = writeln!(
        out,
        "- **Artifact volume metric:** compressed download size from `linux/amd64` OCI/Docker image manifests (config + layers, deduplicated by blob digest across images within each stack; independent of Docker version and storage driver). Stacks R and M also add the host `rdl` binary (`rdl_binary_bytes`); Stack J adds the 3 pinned Maven JARs baked into its HMS/Spark images."
    );
    let _ = writeln!(
        out,
        "- **Per-stack cgroup budget:** {:.2} CPUs, {} GiB RAM total per stack:\n",
        m.profile.limits.cpus, m.profile.limits.memory_gb
    );
    if !m.service_limits.is_empty() {
        out.push_str("| Stack | Service | CPUs | Memory (MiB) |\n| --- | --- | ---: | ---: |\n");
        for (stack, svcs) in &m.service_limits {
            for (svc, lim) in svcs {
                let _ = writeln!(
                    out,
                    "| {stack} | {svc} | {:.2} | {} |",
                    lim.cpus, lim.memory_mb
                );
            }
        }
        out.push('\n');
    }

    // 3. Charts
    out.push_str("## Charts\n\n");
    out.push_str("### Idle and Peak Memory\n\n");
    out.push_str("![Idle and Peak Memory](charts/memory.svg)\n\n");
    out.push_str("### Cold Start Time\n\n");
    out.push_str("![Cold Start Time](charts/cold_start.svg)\n\n");
    let workload = run_workload(run);
    let _ = writeln!(
        out,
        "### {} {}-Query Warm Latency (Log Scale)\n",
        workload.title(),
        workload.query_count()
    );
    for (scale, file) in latency_charts {
        let _ = writeln!(out, "#### SF{scale}\n");
        let _ = writeln!(
            out,
            "![{} SF{scale} Warm Query Latency](charts/{file})\n",
            workload.title()
        );
    }
    if workload == Workload::Bank {
        render_bank_tables(&mut out, run);
    }

    // 4. Summary Table
    out.push_str("## Summary\n\n");
    out.push_str(
        "| Scale | Stack | Config | Status | Cold Start (s) | Seed (s) | Idle Mem Med [min–max] (MiB) | Peak Mem Med [min–max] (MiB) | Warm Round Med [min–max] (s) | CPU Total (s) | Artifact Total (MiB) | MATCH/MISMATCH/FAIL |\n",
    );
    out.push_str("| --- | --- | --- | --- | ---: | ---: | --- | --- | --- | ---: | ---: | --- |\n");

    let sorted_rows = sort_summary_rows(&run.summary, scales, series);
    for r in &sorted_rows {
        let _ = writeln!(
            out,
            "| SF{} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {}/{}/{} |",
            r.scale,
            r.stack,
            r.config,
            r.run_status,
            fmt_opt_secs(r.cold_start_ms),
            fmt_opt_secs(r.seed_ms),
            fmt_mib_range(
                r.idle_mem_bytes_median,
                r.idle_mem_bytes_min,
                r.idle_mem_bytes_max
            ),
            fmt_mib_range(
                r.peak_mem_bytes_median,
                r.peak_mem_bytes_min,
                r.peak_mem_bytes_max
            ),
            fmt_secs_range(
                r.warm_round_total_ms_median,
                r.warm_round_total_ms_min,
                r.warm_round_total_ms_max
            ),
            fmt_opt_f64_2(r.cpu_secs_total),
            fmt_opt_bytes_mib(r.image_total_bytes),
            r.match_count,
            r.mismatch_count,
            r.fail_count,
        );
    }

    // 5. Image Volume and CPU Seconds Table (Requirement 1: table only, no chart)
    out.push_str("\n## Artifact Volume and CPU Seconds\n\n");
    out.push_str(
        "| Scale | Stack | Config | Compressed Images (MiB) | `rdl` Binary (MiB) | Total Artifact (MiB) | CPU Total (s) | CPU / Round Med [min–max] (s) |\n",
    );
    out.push_str("| --- | --- | --- | ---: | ---: | ---: | ---: | --- |\n");
    for r in &sorted_rows {
        let _ = writeln!(
            out,
            "| SF{} | {} | {} | {} | {} | {} | {} | {} |",
            r.scale,
            r.stack,
            r.config,
            fmt_opt_bytes_mib(r.container_images_bytes),
            fmt_opt_bytes_mib(r.rdl_binary_bytes),
            fmt_opt_bytes_mib(r.image_total_bytes),
            fmt_opt_f64_2(r.cpu_secs_total),
            fmt_plain_range_2(r.cpu_secs_median, r.cpu_secs_min, r.cpu_secs_max),
        );
    }
    out.push_str("\n> **Artifact volume accounting (`summary.csv`):** `container_images_bytes` is the `linux/amd64` compressed download size (OCI/Docker manifest config + layers, **deduplicated by blob digest** across images within each stack; for Stack J, includes the 3 pinned Maven JARs baked into HMS/Spark). `rdl_binary_bytes` is the host `rdl` binary mounted into R/M workers. `image_total_bytes = container_images_bytes + rdl_binary_bytes`.\n");

    // 6. Optional Reproducibility Comparison (--compare)
    if let Some(cmp) = comparison {
        out.push_str("\n## Reproducibility Comparison\n\n");
        out.push_str(&format_comparison_markdown(cmp));
    }

    // 7. Reproducibility
    out.push_str("\n## How to Reproduce\n\n");
    out.push_str("```sh\n");
    let _ = writeln!(out, "git checkout {}", m.git_commit);
    out.push_str("cargo build --release -p rdl-cli\n");
    let _ = writeln!(
        out,
        "./target/release/rdl bench all --profile {profile_label} --seed {}{}",
        m.seed,
        if workload == Workload::Bank {
            " --workload bank"
        } else {
            ""
        }
    );
    out.push_str("./target/release/rdl bench report <results-dir> [--compare <rerun-dir>]\n");
    out.push_str("```\n\n");

    if !m.locked_images.is_empty() {
        out.push_str("Pinned container image digests (`versions.lock`):\n\n");
        out.push_str("| Component | Image Reference |\n| --- | --- |\n");
        for (k, v) in &m.locked_images {
            let _ = writeln!(out, "| `{k}` | `{v}` |");
        }
        out.push('\n');
    }

    // 8. Known Limitations
    out.push_str("## Known Limitations\n\n");
    out.push_str("- **Single-node only:** all services run on a single host with cgroup limits; distributed multi-node scaling and network shuffle across nodes are not covered.\n");
    out.push_str("- **Read-only analytical workload:** only the 22 TPC-H SQL queries are measured; concurrent multi-user workloads, streaming ingestion throughput, and compaction overhead are outside this benchmark.\n");
    let _ = writeln!(
        out,
        "- **Covered scales:** this report covers {scales_list} only; behavior at larger datasets (e.g. SF100+ or beyond host RAM page cache) may differ."
    );
    out.push_str("- **Host vs bridge networking:** R and M DataFusion worker containers use `--network host` while Spark in Stack J uses the Compose bridge network; both communicate over loopback/local virtual interfaces on the same host.\n");

    out
}

fn sort_summary_rows<'a>(
    rows: &'a [ReportSummaryRow],
    scales: &[String],
    series: &[SeriesKey],
) -> Vec<&'a ReportSummaryRow> {
    let scale_pos: BTreeMap<&str, usize> = scales
        .iter()
        .enumerate()
        .map(|(i, s)| (s.as_str(), i))
        .collect();
    let series_pos: BTreeMap<SeriesKey, usize> = series
        .iter()
        .enumerate()
        .map(|(i, s)| (s.clone(), i))
        .collect();

    let mut out: Vec<&ReportSummaryRow> = rows.iter().collect();
    out.sort_by_key(|r| {
        let sc = scale_pos
            .get(r.scale.as_str())
            .copied()
            .unwrap_or(usize::MAX);
        let sk = series_pos
            .get(&SeriesKey::new(&r.stack, &r.config))
            .copied()
            .unwrap_or(usize::MAX);
        (sc, sk)
    });
    out
}

fn fmt_opt_secs(ms: Option<f64>) -> String {
    ms.map_or_else(|| "—".to_owned(), |v| format!("{:.2}", v / 1000.0))
}

fn fmt_opt_signed_secs(ms: Option<f64>) -> String {
    ms.map_or_else(|| "—".to_owned(), |v| format!("{:+.2}", v / 1000.0))
}

fn fmt_opt_f64_1(v: Option<f64>) -> String {
    v.map_or_else(|| "—".to_owned(), |x| format!("{x:.1}"))
}

fn fmt_opt_signed_f64_1(v: Option<f64>) -> String {
    v.map_or_else(|| "—".to_owned(), |x| format!("{x:+.1}"))
}

fn fmt_opt_f64_2(v: Option<f64>) -> String {
    v.map_or_else(|| "—".to_owned(), |x| format!("{x:.2}"))
}

fn fmt_opt_signed_pct(v: Option<f64>) -> String {
    v.map_or_else(|| "—".to_owned(), |x| format!("{x:+.2}%"))
}

fn fmt_opt_bytes_mib(b: Option<u64>) -> String {
    b.map_or_else(|| "—".to_owned(), |x| format!("{:.1}", x as f64 / MIB))
}

fn fmt_mib_range(med: Option<f64>, min: Option<f64>, max: Option<f64>) -> String {
    match (med, min, max) {
        (Some(m), Some(lo), Some(hi)) => {
            format!("{:.1} [{:.1}–{:.1}]", m / MIB, lo / MIB, hi / MIB)
        }
        (Some(m), _, _) => format!("{:.1}", m / MIB),
        _ => "—".to_owned(),
    }
}

fn fmt_secs_range(med: Option<f64>, min: Option<f64>, max: Option<f64>) -> String {
    match (med, min, max) {
        (Some(m), Some(lo), Some(hi)) => {
            format!("{:.2} [{:.2}–{:.2}]", m / 1000.0, lo / 1000.0, hi / 1000.0)
        }
        (Some(m), _, _) => format!("{:.2}", m / 1000.0),
        _ => "—".to_owned(),
    }
}

fn fmt_plain_range_2(med: Option<f64>, min: Option<f64>, max: Option<f64>) -> String {
    match (med, min, max) {
        (Some(m), Some(lo), Some(hi)) => format!("{m:.2} [{lo:.2}–{hi:.2}]"),
        (Some(m), _, _) => format!("{m:.2}"),
        _ => "—".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deviation_threshold_flags_strictly_above_15_percent() {
        let (_, pct_eq, ex_eq) = compute_deviation(Some(100.0), Some(115.0));
        assert!((pct_eq.unwrap_or(0.0) - 15.0).abs() < 1e-9);
        assert!(!ex_eq);

        let (_, pct_hi, ex_hi) = compute_deviation(Some(100.0), Some(115.1));
        assert!(pct_hi.unwrap_or(0.0) > 15.0);
        assert!(ex_hi);

        let (_, pct_neg, ex_neg) = compute_deviation(Some(100.0), Some(84.0));
        assert!(pct_neg.unwrap_or(0.0) < -15.0);
        assert!(ex_neg);
    }

    #[test]
    fn scale_sorting_is_numeric() {
        let sorted = sort_scale_strings(vec!["10".into(), "1".into(), "0.1".into(), "100".into()]);
        assert_eq!(sorted, vec!["0.1", "1", "10", "100"]);
    }

    #[test]
    fn series_ordering_places_r_m_j_tuned_j_default() {
        let mut s = [
            SeriesKey::new("j", "default"),
            SeriesKey::new("r", "default"),
            SeriesKey::new("j", "tuned"),
            SeriesKey::new("m", "default"),
        ];
        s.sort();
        let labels: Vec<String> = s.iter().map(SeriesKey::short_label).collect();
        assert_eq!(
            labels,
            vec!["r/default", "m/default", "j/tuned", "j/default"]
        );
    }
}
