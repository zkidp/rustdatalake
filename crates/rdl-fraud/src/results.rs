//! Result files: HdrHistogram helpers, raw interval logs and the `fraud_*.csv` tables.

use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::Path,
    time::Duration,
};

use hdrhistogram::{
    Histogram,
    serialization::{V2DeflateSerializer, interval_log::IntervalLogWriterBuilder},
};
use serde::{Deserialize, Serialize};

use crate::{FraudError, Result};

/// Latency histogram in microseconds, 1 µs .. 1 h, 3 significant digits.
pub fn new_hist() -> Histogram<u64> {
    // Constant bounds (low 1 >= 1, high >= 2 * low, sigfig 3 <= 5) are always accepted by
    // hdrhistogram, so this `expect` can never fire (startup-constant exception, AGENTS.md).
    Histogram::new_with_bounds(1, 3_600_000_000, 3).expect("constant histogram bounds are valid")
}

/// Record a microsecond value, clamping into the histogram range.
pub fn record_us(h: &mut Histogram<u64>, us: i64) {
    let v = us.clamp(1, 3_600_000_000) as u64;
    h.saturating_record(v);
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Percentiles {
    pub count: u64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub p999_ms: f64,
    pub max_ms: f64,
    pub mean_ms: f64,
}

impl Percentiles {
    pub fn of(h: &Histogram<u64>) -> Self {
        if h.is_empty() {
            return Self::default();
        }
        let ms = |us: u64| us as f64 / 1000.0;
        Self {
            count: h.len(),
            p50_ms: ms(h.value_at_quantile(0.50)),
            p95_ms: ms(h.value_at_quantile(0.95)),
            p99_ms: ms(h.value_at_quantile(0.99)),
            p999_ms: ms(h.value_at_quantile(0.999)),
            max_ms: ms(h.max()),
            mean_ms: h.mean() / 1000.0,
        }
    }
}

/// Write one histogram as an HdrHistogram interval log (V2, deflate, base64).
pub fn write_hlog(
    path: &Path,
    tag: &str,
    h: &Histogram<u64>,
    start_unix_ms: i64,
    duration: Duration,
) -> Result<()> {
    let file = File::create(path).map_err(|e| FraudError::io(path, e))?;
    let mut w = BufWriter::new(file);
    let mut ser = V2DeflateSerializer::new();
    let start = Duration::from_millis(start_unix_ms.max(0) as u64);
    let mut log = IntervalLogWriterBuilder::new()
        .with_start_time(std::time::UNIX_EPOCH + start)
        .with_base_time(std::time::UNIX_EPOCH + start)
        .with_max_value_divisor(1000.0)
        .add_comment("unit: microseconds; max values divided by 1000 (ms)")
        .begin_log_with(&mut w, &mut ser)
        .map_err(|e| FraudError::io(path, e))?;
    let tag = hdrhistogram::serialization::interval_log::Tag::new(tag);
    log.write_histogram(h, Duration::ZERO, duration, tag)
        .map_err(|e| FraudError::Data(format!("write {}: {e:?}", path.display())))?;
    drop(log);
    w.flush().map_err(|e| FraudError::io(path, e))?;
    Ok(())
}

/// Append serializable rows to a CSV, writing the header only when the file is new or empty.
pub fn append_csv<T: Serialize>(path: &Path, rows: &[T]) -> Result<()> {
    let new = std::fs::metadata(path).map_or(true, |m| m.len() == 0);
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| FraudError::io(path, e))?;
    let mut w = csv::WriterBuilder::new()
        .has_headers(new)
        .from_writer(BufWriter::new(file));
    for r in rows {
        w.serialize(r)?;
    }
    w.flush().map_err(|e| FraudError::io(path, e))?;
    Ok(())
}

pub fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let text = serde_json::to_string_pretty(value)?;
    std::fs::write(path, text).map_err(|e| FraudError::io(path, e))
}

pub fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T> {
    let text = std::fs::read_to_string(path).map_err(|e| FraudError::io(path, e))?;
    Ok(serde_json::from_str(&text)?)
}

/// Row of `fraud_latency.csv`. `stage` is `client` (generator view, from the scheduled send
/// time) or a decision-service stage: `feature`, `score`, `produce`, `total`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LatencyRow {
    pub group: String,
    pub workload: String,
    pub source: String,
    pub rate: u32,
    pub stage: String,
    pub count: u64,
    pub errors: u64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub p999_ms: f64,
    pub max_ms: f64,
    pub mean_ms: f64,
}

impl LatencyRow {
    pub fn new(key: &RowKey, stage: &str, p: &Percentiles, errors: u64) -> Self {
        Self {
            group: key.group.clone(),
            workload: key.workload.clone(),
            source: key.source.clone(),
            rate: key.rate,
            stage: stage.into(),
            count: p.count,
            errors,
            p50_ms: p.p50_ms,
            p95_ms: p.p95_ms,
            p99_ms: p.p99_ms,
            p999_ms: p.p999_ms,
            max_ms: p.max_ms,
            mean_ms: p.mean_ms,
        }
    }
}

/// Columns shared by every row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowKey {
    pub group: String,
    pub workload: String,
    pub source: String,
    pub rate: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FreshnessRow {
    pub group: String,
    pub source: String,
    pub rate: u32,
    pub probes: u64,
    pub timeouts: u64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DetectionRow {
    pub group: String,
    pub source: String,
    pub rate: u32,
    pub fraud_type: String,
    pub txns: u64,
    /// Decided `review` or `decline`.
    pub flagged: u64,
    pub recall: f64,
    /// Burst only: transactions from the 6th on (velocity rule should fire) that were approved.
    pub missed_should_flag: u64,
    /// Burst only: mean of min(seen, k) / k over the k-th burst transaction (k >= 1), where
    /// `seen` is the decision's `cnt_1m`.
    pub mean_seen_ratio: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AlertRow {
    pub group: String,
    pub source: String,
    pub rate: u32,
    pub rule: String,
    pub alerts: u64,
    pub unmatched: u64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ThroughputRow {
    pub group: String,
    pub workload: String,
    pub source: String,
    pub rate: u32,
    pub measure_secs: f64,
    pub sent: u64,
    pub completed: u64,
    pub errors: u64,
    pub achieved_rate: f64,
    /// Reference late (dropped) events computed from the topic; must be 0 for a valid check.
    pub ref_late: u64,
    /// Engine-reported late events (empty when the engine does not publish the counter).
    pub engine_late: Option<i64>,
    /// Seconds from load end until the store stopped changing.
    pub settle_secs: f64,
    pub check: String,
    pub offline_decisions: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CheckRow {
    pub group: String,
    pub workload: String,
    pub source: String,
    pub rate: u32,
    pub table: String,
    pub expected_rows: u64,
    pub actual_rows: u64,
    pub mismatches: u64,
    pub status: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_and_files() -> Result<()> {
        let mut h = new_hist();
        for v in 1..=1000 {
            record_us(&mut h, v * 1000);
        }
        let p = Percentiles::of(&h);
        assert_eq!(p.count, 1000);
        assert!((p.p50_ms - 500.0).abs() < 1.0);
        assert!((p.p99_ms - 990.0).abs() < 1.0);
        assert!((p.max_ms - 1000.0).abs() < 1.0);
        let dir = tempfile::tempdir().map_err(|e| FraudError::io("tmp", e))?;
        let hlog = dir.path().join("x.hlog");
        write_hlog(
            &hlog,
            "client",
            &h,
            1_765_238_400_000,
            Duration::from_secs(60),
        )?;
        let text = std::fs::read_to_string(&hlog).map_err(|e| FraudError::io(&hlog, e))?;
        assert!(text.contains("Tag=client"));
        let csvp = dir.path().join("a.csv");
        let row = FreshnessRow {
            group: "ref".into(),
            source: "synthetic".into(),
            rate: 500,
            probes: 1,
            timeouts: 0,
            p50_ms: 1.0,
            p95_ms: 1.0,
            p99_ms: 1.0,
            max_ms: 1.0,
        };
        append_csv(&csvp, std::slice::from_ref(&row))?;
        append_csv(&csvp, &[row])?;
        let text = std::fs::read_to_string(&csvp).map_err(|e| FraudError::io(&csvp, e))?;
        assert_eq!(text.lines().count(), 3);
        Ok(())
    }
}
