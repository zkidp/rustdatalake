//! Consistency checks (`rdl bench fraud check`).
//!
//! 1. Bucket/dedup/alert check: rebuild the answer key by folding the `txn` / `transfer`
//!    topics (offset order) through the reference implementation, export the engine's store
//!    and the `alerts` topic, and compare row by row. Any difference is a MISMATCH; the first
//!    20 differences are listed.
//! 2. Offline decision check (W1): with the store settled, decide a fixed sample of 10 000
//!    transactions from the topic through the service in dry-run mode and compare every
//!    field with the reference decision computed from the reference state.

use std::{
    collections::{BTreeMap, HashSet},
    fmt::Debug,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

use crate::{
    FraudError, Result,
    contract::{self, RETAIN_W1_BUCKET_MS, TOPIC_ALERTS, TOPIC_TRANSFER, TOPIC_TXN},
    event::{Alert, Transfer, Txn},
    features::{BucketRange, merge_windows},
    history::Profiles,
    kafka::{self, Broker},
    load::WorkloadKind,
    reference::{AlertThresholds, RefState},
    results::CheckRow,
    rules::{RuleConfig, decide},
    serve::DecideResponse,
    store::{AnyStore, FeatureStore, StoreExport, ref_snapshot},
};

pub const MAX_LISTED_DIFFS: usize = 20;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CheckOptions {
    pub group: String,
    pub source: String,
    pub rate: u32,
    pub workload: WorkloadKind,
    pub broker: String,
    pub feature_store: String,
    pub thresholds: AlertThresholds,
    pub rules: RuleConfig,
    pub profiles_file: Option<PathBuf>,
    pub model_file: Option<PathBuf>,
    /// Decision service for the offline decision check (W1); `None` skips it.
    pub serve_url: Option<String>,
    pub offline_decisions: usize,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CheckOutcome {
    pub rows: Vec<CheckRow>,
    pub diffs: Vec<String>,
    pub ref_events: u64,
    pub ref_late: u64,
    pub engine_late: Option<i64>,
    pub offline_checked: usize,
    pub offline_mismatches: usize,
    pub offline_diffs: Vec<String>,
}

impl CheckOutcome {
    pub fn tables_match(&self) -> bool {
        self.rows.iter().all(|r| r.status == "MATCH")
    }

    /// `MATCH` only when every table matches **and** the reference saw no late events; with late
    /// events consistency is undefined (CONTRACT.md §4.2) and the tier is reported as `LATE`.
    pub fn status(&self) -> &'static str {
        if !self.tables_match() {
            "MISMATCH"
        } else if self.ref_late > 0 {
            "LATE"
        } else {
            "MATCH"
        }
    }

    pub fn offline_status(&self) -> String {
        if self.offline_checked == 0 {
            "skipped".into()
        } else if self.offline_mismatches == 0 {
            format!("MATCH ({})", self.offline_checked)
        } else {
            format!(
                "MISMATCH ({}/{})",
                self.offline_mismatches, self.offline_checked
            )
        }
    }
}

/// Compare two key-sorted row sets; returns the mismatch count and appends readable diffs.
pub fn diff_rows<T, K>(
    table: &str,
    expected: &[T],
    actual: &[T],
    key: impl Fn(&T) -> K,
    diffs: &mut Vec<String>,
) -> u64
where
    T: PartialEq + Debug,
    K: Ord + Debug,
{
    let exp: BTreeMap<K, &T> = expected.iter().map(|r| (key(r), r)).collect();
    let act: BTreeMap<K, &T> = actual.iter().map(|r| (key(r), r)).collect();
    let mut n = 0;
    let mut note = |s: String, diffs: &mut Vec<String>| {
        n += 1;
        if diffs.len() < MAX_LISTED_DIFFS {
            diffs.push(s);
        }
    };
    if act.len() != actual.len() {
        note(
            format!(
                "{table}: duplicate keys in the engine output ({} rows, {} keys)",
                actual.len(),
                act.len()
            ),
            diffs,
        );
    }
    for (k, e) in &exp {
        match act.get(k) {
            None => note(format!("{table} {k:?}: missing (expected {e:?})"), diffs),
            Some(a) if a != e => note(format!("{table} {k:?}: expected {e:?}, got {a:?}"), diffs),
            Some(_) => {}
        }
    }
    for (k, a) in &act {
        if !exp.contains_key(k) {
            note(format!("{table} {k:?}: unexpected row {a:?}"), diffs);
        }
    }
    n
}

fn row(o: &CheckOptions, table: &str, expected: usize, actual: usize, mismatches: u64) -> CheckRow {
    CheckRow {
        group: o.group.clone(),
        workload: o.workload.as_str().into(),
        source: o.source.clone(),
        rate: o.rate,
        table: table.into(),
        expected_rows: expected as u64,
        actual_rows: actual as u64,
        mismatches,
        status: if mismatches == 0 { "MATCH" } else { "MISMATCH" }.into(),
    }
}

/// Fold a topic through the reference implementation.
pub async fn reference_from_topics(
    broker: &Broker,
    workload: WorkloadKind,
    th: AlertThresholds,
) -> Result<(RefState, Vec<Txn>)> {
    let mut state = RefState::new(th);
    let mut txns = Vec::new();
    match workload {
        WorkloadKind::W1 => {
            for f in kafka::read_all(&broker.partition(TOPIC_TXN).await?).await? {
                let t: Txn = serde_json::from_slice(&f.value)
                    .map_err(|e| FraudError::Data(format!("txn offset {}: {e}", f.offset)))?;
                state.apply_txn(&t);
                txns.push(t);
            }
        }
        WorkloadKind::W2 => {
            for f in kafka::read_all(&broker.partition(TOPIC_TRANSFER).await?).await? {
                let t: Transfer = serde_json::from_slice(&f.value)
                    .map_err(|e| FraudError::Data(format!("transfer offset {}: {e}", f.offset)))?;
                state.apply_transfer(&t);
            }
        }
    }
    Ok((state, txns))
}

/// Compare a reference state with a store export (and engine alerts for W2).
pub fn compare(
    o: &CheckOptions,
    reference: &RefState,
    export: &StoreExport,
    engine_alerts: &[Alert],
    out: &mut CheckOutcome,
) {
    match o.workload {
        WorkloadKind::W1 => {
            let horizon = reference.w1_max_event_time().map_or(i64::MIN, |m| {
                contract::bucket_start(m) - RETAIN_W1_BUCKET_MS
            });
            let keep = |b: i64| b >= horizon;
            let exp: Vec<_> = reference
                .w1_bucket_rows()
                .into_iter()
                .filter(|r| keep(r.bucket_start))
                .collect();
            let act: Vec<_> = export
                .w1_buckets
                .iter()
                .filter(|r| keep(r.bucket_start))
                .cloned()
                .collect();
            let n = diff_rows(
                "w1_bucket",
                &exp,
                &act,
                |r| (r.account_id, r.bucket_start),
                &mut out.diffs,
            );
            out.rows.push(row(o, "w1_bucket", exp.len(), act.len(), n));
            let exp = reference.w1_day_rows();
            let n = diff_rows(
                "w1_day_merchants",
                &exp,
                &export.w1_days,
                |r| (r.account_id, r.day),
                &mut out.diffs,
            );
            out.rows.push(row(
                o,
                "w1_day_merchants",
                exp.len(),
                export.w1_days.len(),
                n,
            ));
        }
        WorkloadKind::W2 => {
            let exp = reference.w2_bucket_rows();
            let n = diff_rows(
                "w2_bucket",
                &exp,
                &export.w2_buckets,
                |r| (r.account_id, r.hour_start),
                &mut out.diffs,
            );
            out.rows
                .push(row(o, "w2_bucket", exp.len(), export.w2_buckets.len(), n));
            let exp = reference.w2_day_rows();
            let n = diff_rows(
                "w2_day_counterparties",
                &exp,
                &export.w2_days,
                |r| (r.account_id, r.day),
                &mut out.diffs,
            );
            out.rows.push(row(
                o,
                "w2_day_counterparties",
                exp.len(),
                export.w2_days.len(),
                n,
            ));
            let mut exp = reference.alerts().to_vec();
            exp.sort();
            let mut act = engine_alerts.to_vec();
            act.sort();
            let n = diff_rows(
                "w2_alert",
                &exp,
                &act,
                |a| (a.account_id, a.day, a.rule),
                &mut out.diffs,
            );
            out.rows.push(row(o, "w2_alert", exp.len(), act.len(), n));
        }
    }
}

/// Continuous unchanged duration after which the engine is judged to have stopped (T37 2026-12-11).
pub const DEFAULT_STALL_SECS: u64 = 60;
/// Sampling cadence for the settle missing-row trace (T37 2026-12-11).
pub const SETTLE_TRACE_INTERVAL_SECS: f64 = 10.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SettleReason {
    /// (a) Exported store + alerts matched the reference state.
    Matched,
    /// (b) Store + alerts did not change for `stall_secs` (60 s) while still differing from ref.
    Stalled,
    /// (c) Reached `settle_timeout_secs` (300 s) while still changing (backlog).
    Backlog,
}

/// One point of the settle drain trace (recorded every ~10 s plus start and end).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SettlePoint {
    pub elapsed_secs: f64,
    pub expected_rows: u64,
    pub actual_rows: u64,
    pub missing_rows: u64,
    pub mismatches: u64,
    pub alerts_hw: i64,
    pub changed: bool,
}

/// Outcome of reference-guided settling (T37 2026-12-11 revision).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SettleOutcome {
    pub reason: SettleReason,
    /// Total elapsed seconds from end of load flush to settle termination.
    pub settle_secs: f64,
    /// Elapsed seconds of the last observed store/alerts change (distinguishes quick stall from slow drain).
    pub last_change_secs: f64,
    pub trace: Vec<SettlePoint>,
}

/// Poll the store until `stable_polls` consecutive exports (2 s apart) are identical.
/// Returns the seconds waited and the last export.
pub async fn wait_settled(
    store: &AnyStore,
    broker: &Broker,
    stable_polls: u32,
    timeout: Duration,
) -> Result<(f64, StoreExport)> {
    let alerts = broker.partition(TOPIC_ALERTS).await?;
    let start = Instant::now();
    let mut last: Option<(StoreExport, i64)> = None;
    let mut stable = 0;
    loop {
        let mut e = store.export().await?;
        e.sort();
        let hw = kafka::high_watermark(&alerts).await?;
        if last.as_ref().is_some_and(|(p, h)| *p == e && *h == hw) {
            stable += 1;
        } else {
            stable = 0;
        }
        if stable >= stable_polls {
            return Ok((start.elapsed().as_secs_f64(), e));
        }
        if start.elapsed() >= timeout {
            tracing::warn!("store did not settle within {timeout:?}; checking anyway");
            return Ok((start.elapsed().as_secs_f64(), e));
        }
        last = Some((e, hw));
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Reference-guided settling (T37 2026-12-11): repeatedly export and compare against `reference`
/// until (a) exact match, (b) unchanged for `stall_duration` (60 s), or (c) `timeout` (300 s)
/// while still changing (`Backlog`). Records missing rows every ~10 s in `SettleOutcome::trace`.
pub async fn wait_settled_against_ref(
    o: &CheckOptions,
    reference: &RefState,
    store: &AnyStore,
    broker: &Broker,
    stall_duration: Duration,
    timeout: Duration,
) -> Result<(SettleOutcome, StoreExport, Vec<Alert>)> {
    type AlertCache = Arc<std::sync::Mutex<Option<(i64, Vec<Alert>)>>>;
    let alerts_part = Arc::new(broker.partition(TOPIC_ALERTS).await?);
    let cached_alerts: AlertCache = Arc::new(std::sync::Mutex::new(None));
    let workload = o.workload;
    wait_settled_loop(
        o,
        reference,
        stall_duration,
        timeout,
        Duration::from_secs(2),
        SETTLE_TRACE_INTERVAL_SECS,
        || {
            let alerts_part = Arc::clone(&alerts_part);
            let cached_alerts = Arc::clone(&cached_alerts);
            async move {
                let mut export = store.export().await?;
                export.sort();
                let hw = kafka::high_watermark(&alerts_part).await?;
                let engine_alerts = match workload {
                    WorkloadKind::W2 => {
                        let cached = cached_alerts.lock().ok().and_then(|g| {
                            g.as_ref()
                                .filter(|(prev_hw, _)| *prev_hw == hw)
                                .map(|(_, a)| a.clone())
                        });
                        if let Some(prev) = cached {
                            prev
                        } else {
                            let parsed = kafka::read_all(&alerts_part)
                                .await?
                                .into_iter()
                                .map(|f| {
                                    serde_json::from_slice::<Alert>(&f.value).map_err(|e| {
                                        FraudError::Data(format!("alert offset {}: {e}", f.offset))
                                    })
                                })
                                .collect::<Result<Vec<_>>>()?;
                            if let Ok(mut g) = cached_alerts.lock() {
                                *g = Some((hw, parsed.clone()));
                            }
                            parsed
                        }
                    }
                    WorkloadKind::W1 => Vec::new(),
                };
                Ok((export, hw, engine_alerts))
            }
        },
    )
    .await
}

async fn wait_settled_loop<F, Fut>(
    o: &CheckOptions,
    reference: &RefState,
    stall_duration: Duration,
    timeout: Duration,
    poll_interval: Duration,
    trace_interval_secs: f64,
    mut poll_fn: F,
) -> Result<(SettleOutcome, StoreExport, Vec<Alert>)>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(StoreExport, i64, Vec<Alert>)>>,
{
    let start = tokio::time::Instant::now();
    let mut last_change_at = start;
    let mut last_snapshot: Option<(StoreExport, i64)> = None;
    let mut last_trace_secs: Option<f64> = None;
    let mut trace: Vec<SettlePoint> = Vec::new();

    loop {
        let (export, hw, engine_alerts) = poll_fn().await?;
        let now = tokio::time::Instant::now();
        let elapsed_secs = now.duration_since(start).as_secs_f64();

        let mut tmp = CheckOutcome::default();
        compare(o, reference, &export, &engine_alerts, &mut tmp);
        let matches = tmp.tables_match();
        let expected_rows: u64 = tmp.rows.iter().map(|r| r.expected_rows).sum();
        let actual_rows: u64 = tmp.rows.iter().map(|r| r.actual_rows).sum();
        let missing_rows: u64 = tmp
            .rows
            .iter()
            .map(|r| r.expected_rows.saturating_sub(r.actual_rows))
            .sum();
        let mismatches: u64 = tmp.rows.iter().map(|r| r.mismatches).sum();

        let changed = match &last_snapshot {
            None => {
                last_change_at = now;
                true
            }
            Some((prev_exp, prev_hw)) => {
                let c = *prev_exp != export || *prev_hw != hw;
                if c {
                    last_change_at = now;
                }
                c
            }
        };

        let make_point = || SettlePoint {
            elapsed_secs,
            expected_rows,
            actual_rows,
            missing_rows,
            mismatches,
            alerts_hw: hw,
            changed,
        };

        let should_trace =
            last_trace_secs.is_none_or(|prev| elapsed_secs - prev >= trace_interval_secs - 1e-6);
        if should_trace {
            trace.push(make_point());
            last_trace_secs = Some(elapsed_secs);
        }

        let stalled = now.duration_since(last_change_at) >= stall_duration;
        let timed_out = now.duration_since(start) >= timeout;
        let done_reason = if matches {
            Some(SettleReason::Matched)
        } else if stalled {
            Some(SettleReason::Stalled)
        } else if timed_out {
            Some(SettleReason::Backlog)
        } else {
            None
        };

        if let Some(reason) = done_reason {
            if !should_trace {
                trace.push(make_point());
            }
            let last_change_secs = last_change_at.duration_since(start).as_secs_f64();
            if reason == SettleReason::Backlog {
                tracing::warn!(
                    elapsed_secs,
                    missing_rows,
                    mismatches,
                    "store still changing at settle timeout ({timeout:?}); recording BACKLOG"
                );
            }
            return Ok((
                SettleOutcome {
                    reason,
                    settle_secs: elapsed_secs,
                    last_change_secs,
                    trace,
                },
                export,
                engine_alerts,
            ));
        }

        last_snapshot = Some((export, hw));
        tokio::time::sleep(poll_interval).await;
    }
}

/// Run comparison + optional offline decision check against a pre-fetched reference and export.
pub async fn run_with_snapshot(
    o: &CheckOptions,
    reference: &RefState,
    txns: &[Txn],
    export: &StoreExport,
    engine_alerts: &[Alert],
    store: &AnyStore,
) -> Result<CheckOutcome> {
    let mut out = CheckOutcome {
        ref_events: match o.workload {
            WorkloadKind::W1 => reference.w1_applied() + reference.w1_late(),
            WorkloadKind::W2 => reference.w2_applied() + reference.w2_late(),
        },
        ref_late: match o.workload {
            WorkloadKind::W1 => reference.w1_late(),
            WorkloadKind::W2 => reference.w2_late(),
        },
        engine_late: store.late_dropped(o.workload.as_str()).await?,
        ..CheckOutcome::default()
    };
    compare(o, reference, export, engine_alerts, &mut out);
    if o.workload == WorkloadKind::W1
        && let Some(url) = &o.serve_url
    {
        offline_decisions(o, url, reference, txns, &mut out).await?;
    }
    Ok(out)
}

/// `min(n, len)` evenly spaced transactions (index `i * len / n`, offset order), probe
/// transactions excluded (by `txn_id`: replayed datasets use real account numbers, which can be
/// larger than the probe account range).
pub fn offline_sample(txns: &[Txn], n: usize) -> Vec<Txn> {
    let pool: Vec<&Txn> = txns
        .iter()
        .filter(|t| t.txn_id < crate::source::synthetic::PROBE_TXN_ID_BASE)
        .collect();
    if pool.is_empty() || n == 0 {
        return Vec::new();
    }
    let take = n.min(pool.len());
    (0..take)
        .map(|i| pool[i * pool.len() / take].clone())
        .collect()
}

/// Full check against a running stack (the store is assumed settled).
pub async fn run(o: &CheckOptions) -> Result<CheckOutcome> {
    let broker = Broker::connect(&o.broker).await?;
    let store = AnyStore::connect(&o.feature_store, 2).await?;
    let (reference, txns) = reference_from_topics(&broker, o.workload, o.thresholds).await?;
    let mut export = store.export().await?;
    export.sort();
    let engine_alerts = match o.workload {
        WorkloadKind::W2 => kafka::read_all(&broker.partition(TOPIC_ALERTS).await?)
            .await?
            .into_iter()
            .map(|f| {
                serde_json::from_slice::<Alert>(&f.value)
                    .map_err(|e| FraudError::Data(format!("alert offset {}: {e}", f.offset)))
            })
            .collect::<Result<Vec<_>>>()?,
        WorkloadKind::W1 => Vec::new(),
    };
    let mut out = CheckOutcome {
        ref_events: match o.workload {
            WorkloadKind::W1 => reference.w1_applied() + reference.w1_late(),
            WorkloadKind::W2 => reference.w2_applied() + reference.w2_late(),
        },
        ref_late: match o.workload {
            WorkloadKind::W1 => reference.w1_late(),
            WorkloadKind::W2 => reference.w2_late(),
        },
        engine_late: store.late_dropped(o.workload.as_str()).await?,
        ..CheckOutcome::default()
    };
    compare(o, &reference, &export, &engine_alerts, &mut out);
    if o.workload == WorkloadKind::W1
        && let Some(url) = &o.serve_url
    {
        offline_decisions(o, url, &reference, &txns, &mut out).await?;
    }
    Ok(out)
}

async fn offline_decisions(
    o: &CheckOptions,
    serve_url: &str,
    reference: &RefState,
    txns: &[Txn],
    out: &mut CheckOutcome,
) -> Result<()> {
    let sample = offline_sample(txns, o.offline_decisions);
    let profiles = Arc::new(match &o.profiles_file {
        Some(p) => Profiles::load(p)?,
        None => Profiles::default(),
    });
    let scorer = crate::serve::load_scorer(o.model_file.as_deref())?;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let url = format!("{}/decide?dry_run=true", serve_url.trim_end_matches('/'));
    for chunk in sample.chunks(64) {
        let mut set = tokio::task::JoinSet::new();
        for t in chunk.iter().cloned() {
            let (http, url) = (http.clone(), url.clone());
            set.spawn(async move {
                let r = http.post(&url).json(&t).send().await;
                let parsed = match r {
                    Ok(resp) if resp.status().is_success() => resp
                        .json::<DecideResponse>()
                        .await
                        .map_err(|e| e.to_string()),
                    Ok(resp) => Err(format!("HTTP {}", resp.status())),
                    Err(e) => Err(e.to_string()),
                };
                (t, parsed)
            });
        }
        while let Some(joined) = set.join_next().await {
            let (t, got) =
                joined.map_err(|e| FraudError::Data(format!("offline decision task: {e}")))?;
            let range = BucketRange::for_event(t.event_time);
            let snap = ref_snapshot(
                reference,
                t.account_id,
                range,
                contract::day_start(t.event_time),
            );
            let w = merge_windows(range, &snap);
            let d = decide(&t, &w, profiles.get(t.account_id), &scorer, &o.rules);
            out.offline_checked += 1;
            let problem = match got {
                Err(e) => Some(format!("txn {}: request failed: {e}", t.txn_id)),
                Ok(g) => {
                    if g.decision != d.decision
                        || g.rules != d.rules
                        || g.score.to_bits() != d.score.to_bits()
                        || g.features != w
                        || g.bucket_from != range.from
                        || g.bucket_to != range.to
                    {
                        Some(format!(
                            "txn {}: expected {:?} {:?} score {} features {:?}; got {:?} {:?} score {} features {:?}",
                            t.txn_id,
                            d.decision,
                            d.rules,
                            d.score,
                            w,
                            g.decision,
                            g.rules,
                            g.score,
                            g.features
                        ))
                    } else {
                        None
                    }
                }
            };
            if let Some(p) = problem {
                out.offline_mismatches += 1;
                if out.offline_diffs.len() < MAX_LISTED_DIFFS {
                    out.offline_diffs.push(p);
                }
            }
        }
    }
    Ok(())
}

/// Count of distinct alert keys, for sanity reporting.
pub fn alert_keys(alerts: &[Alert]) -> usize {
    alerts
        .iter()
        .map(|a| (a.account_id, a.day, a.rule))
        .collect::<HashSet<_>>()
        .len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        event::AlertRule,
        reference::{W1BucketRow, W2BucketRow},
    };

    const T0: i64 = 1_765_238_400_000;

    fn opts(w: WorkloadKind) -> CheckOptions {
        CheckOptions {
            group: "ref".into(),
            source: "synthetic".into(),
            rate: 500,
            workload: w,
            broker: String::new(),
            feature_store: "memory:".into(),
            thresholds: AlertThresholds::default(),
            rules: RuleConfig::default(),
            profiles_file: None,
            model_file: None,
            serve_url: None,
            offline_decisions: 0,
        }
    }

    fn txn(id: i64, t: i64, account: i64) -> Txn {
        Txn {
            txn_id: id,
            event_time: t,
            account_id: account,
            merchant_id: id % 3,
            category: String::new(),
            amount_cents: 50 + id,
            city_id: id,
            device_id: 1,
            channel: String::new(),
        }
    }

    #[test]
    fn identical_export_matches_and_differences_are_listed() {
        let mut s = RefState::new(AlertThresholds::default());
        for i in 0..50 {
            s.apply_txn(&txn(i, T0 + i * 700, i % 4));
        }
        let export = StoreExport {
            w1_buckets: s.w1_bucket_rows(),
            w1_days: s.w1_day_rows(),
            ..StoreExport::default()
        };
        let mut out = CheckOutcome::default();
        compare(&opts(WorkloadKind::W1), &s, &export, &[], &mut out);
        assert_eq!(out.status(), "MATCH");
        assert!(out.diffs.is_empty());

        let mut bad = export.clone();
        bad.w1_buckets[0].cnt += 1;
        bad.w1_buckets.remove(1);
        bad.w1_buckets.push(W1BucketRow {
            account_id: 999,
            bucket_start: T0,
            cnt: 1,
            sum_cents: 1,
            max_cents: 1,
            small_cnt: 1,
            last_event_time: T0,
            last_city_id: 1,
        });
        let mut out = CheckOutcome::default();
        compare(&opts(WorkloadKind::W1), &s, &bad, &[], &mut out);
        assert_eq!(out.status(), "MISMATCH");
        assert_eq!(out.rows[0].mismatches, 3);
        assert_eq!(out.rows[1].status, "MATCH");
        assert_eq!(out.diffs.len(), 3);
    }

    #[test]
    fn late_reference_events_invalidate_a_match() {
        let mut out = CheckOutcome {
            rows: vec![row(&opts(WorkloadKind::W1), "w1_bucket", 1, 1, 0)],
            ..CheckOutcome::default()
        };
        assert_eq!(out.status(), "MATCH");
        out.ref_late = 1;
        assert_eq!(out.status(), "LATE");
    }

    #[test]
    fn old_buckets_outside_retention_are_not_compared() {
        let mut s = RefState::new(AlertThresholds::default());
        s.apply_txn(&txn(1, T0, 1));
        s.apply_txn(&txn(2, T0 + 2 * 3_600_000, 1));
        // Engine already expired the old bucket.
        let export = StoreExport {
            w1_buckets: s
                .w1_bucket_rows()
                .into_iter()
                .filter(|r| r.bucket_start > T0)
                .collect(),
            w1_days: s.w1_day_rows(),
            ..StoreExport::default()
        };
        let mut out = CheckOutcome::default();
        compare(&opts(WorkloadKind::W1), &s, &export, &[], &mut out);
        assert_eq!(out.status(), "MATCH");
    }

    #[test]
    fn duplicate_or_wrong_alerts_mismatch() {
        let mut s = RefState::new(AlertThresholds::default());
        for i in 0..3 {
            s.apply_transfer(&Transfer {
                transfer_id: i + 1,
                event_time: T0 + i,
                from_account: 5,
                to_account: 6 + i,
                from_bank: 1,
                to_bank: 1,
                amount_cents: 950_000,
                currency: String::new(),
                payment_format: String::new(),
            });
        }
        let export = StoreExport {
            w2_buckets: s.w2_bucket_rows(),
            w2_days: s.w2_day_rows(),
            ..StoreExport::default()
        };
        let good = s.alerts().to_vec();
        assert_eq!(good.len(), 1);
        let mut out = CheckOutcome::default();
        compare(&opts(WorkloadKind::W2), &s, &export, &good, &mut out);
        assert_eq!(out.status(), "MATCH");

        let dup = vec![good[0].clone(), good[0].clone()];
        let mut out = CheckOutcome::default();
        compare(&opts(WorkloadKind::W2), &s, &export, &dup, &mut out);
        assert_eq!(out.status(), "MISMATCH");

        let late = vec![Alert {
            trigger_transfer_id: 2,
            trigger_event_time: T0 + 1,
            ..good[0].clone()
        }];
        let mut out = CheckOutcome::default();
        compare(&opts(WorkloadKind::W2), &s, &export, &late, &mut out);
        assert_eq!(out.status(), "MISMATCH");
        assert_eq!(late[0].rule, AlertRule::Structuring);

        let mut bad = export;
        bad.w2_buckets.push(W2BucketRow {
            account_id: 1,
            hour_start: T0,
            ..W2BucketRow::default()
        });
        let mut out = CheckOutcome::default();
        compare(&opts(WorkloadKind::W2), &s, &bad, &good, &mut out);
        assert_eq!(out.rows[0].status, "MISMATCH");
    }

    #[test]
    fn offline_sample_is_deterministic_and_bounded() {
        let txns: Vec<Txn> = (0..25_000).map(|i| txn(i, T0 + i, i % 100)).collect();
        let s = offline_sample(&txns, 10_000);
        assert_eq!(s.len(), 10_000);
        assert_eq!(s[1].txn_id, 2);
        assert_eq!(s[2].txn_id, 5);
        assert_eq!(offline_sample(&txns, 10_000), s);
        let small = offline_sample(&txns[..10], 10_000);
        assert_eq!(small.len(), 10);
    }
}

#[cfg(test)]
mod sample_tests {
    use super::*;

    /// Sparkov account numbers are far above the probe account range; only probe transactions
    /// (by id) are excluded.
    #[test]
    fn large_account_numbers_are_sampled_probe_txns_are_not() {
        let mk = |id: i64, account: i64| Txn {
            txn_id: id,
            event_time: 0,
            account_id: account,
            merchant_id: 0,
            category: String::new(),
            amount_cents: 1,
            city_id: 0,
            device_id: 0,
            channel: String::new(),
        };
        let probe = crate::source::synthetic::PROBE_TXN_ID_BASE;
        let txns = vec![
            mk(1, 4_992_346_398_065_154_184),
            mk(probe, crate::source::synthetic::PROBE_ACCOUNT_BASE),
            mk(2, 60_416_207_185),
        ];
        let s = offline_sample(&txns, 10);
        assert_eq!(s.iter().map(|t| t.txn_id).collect::<Vec<_>>(), [1, 2]);
    }
}

#[cfg(test)]
mod settle_tests {
    use super::*;
    use crate::event::Txn;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const T0: i64 = 1_765_238_400_000;

    fn make_ref_and_opts(n: i64) -> (RefState, CheckOptions) {
        let mut s = RefState::new(AlertThresholds::default());
        for i in 0..n {
            s.apply_txn(&Txn {
                txn_id: i + 1,
                event_time: T0 + i * 100,
                account_id: i,
                merchant_id: 1,
                category: String::new(),
                amount_cents: 500,
                city_id: 1,
                device_id: 1,
                channel: String::new(),
            });
        }
        let o = CheckOptions {
            group: "r-redis".into(),
            source: "synthetic".into(),
            rate: 1000,
            workload: WorkloadKind::W1,
            broker: String::new(),
            feature_store: "memory:".into(),
            thresholds: AlertThresholds::default(),
            rules: RuleConfig::default(),
            profiles_file: None,
            model_file: None,
            serve_url: None,
            offline_decisions: 0,
        };
        (s, o)
    }

    fn partial_export(reference: &RefState, take: usize) -> StoreExport {
        let mut e = StoreExport {
            w1_buckets: reference.w1_bucket_rows().into_iter().take(take).collect(),
            w1_days: reference.w1_day_rows().into_iter().take(take).collect(),
            ..StoreExport::default()
        };
        e.sort();
        e
    }

    #[tokio::test(start_paused = true)]
    async fn settle_case_a_matches_reference_promptly() -> Result<()> {
        let (reference, o) = make_ref_and_opts(10);
        let calls = AtomicUsize::new(0);
        let (out, _, _) = wait_settled_loop(
            &o,
            &reference,
            Duration::from_secs(60),
            Duration::from_secs(300),
            Duration::from_secs(2),
            10.0,
            || {
                let c = calls.fetch_add(1, Ordering::SeqCst);
                let take = match c {
                    0 => 4,
                    1 => 7,
                    _ => 10,
                };
                let exp = partial_export(&reference, take);
                async move { Ok((exp, 0, Vec::new())) }
            },
        )
        .await?;
        assert_eq!(out.reason, SettleReason::Matched);
        assert!((out.settle_secs - 4.0).abs() < 0.01);
        assert_eq!(out.trace.last().map(|p| p.missing_rows), Some(0));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn settle_case_b_stalled_for_60s_reports_stalled() -> Result<()> {
        let (reference, o) = make_ref_and_opts(10);
        let calls = AtomicUsize::new(0);
        let (out, _, _) = wait_settled_loop(
            &o,
            &reference,
            Duration::from_secs(60),
            Duration::from_secs(300),
            Duration::from_secs(2),
            10.0,
            || {
                let c = calls.fetch_add(1, Ordering::SeqCst);
                // Progresses at t=0 (4 rows) and t=2s (6 rows), then stalls forever at 6 rows.
                let take = if c == 0 { 4 } else { 6 };
                let exp = partial_export(&reference, take);
                async move { Ok((exp, 0, Vec::new())) }
            },
        )
        .await?;
        assert_eq!(out.reason, SettleReason::Stalled);
        assert!((out.last_change_secs - 2.0).abs() < 0.01);
        assert!((out.settle_secs - 62.0).abs() < 0.01);
        assert!(out.trace.len() >= 7);
        assert_eq!(out.trace.last().map(|p| p.missing_rows), Some(8));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn settle_case_c_changing_at_timeout_reports_backlog() -> Result<()> {
        let (reference, o) = make_ref_and_opts(500);
        let calls = AtomicUsize::new(0);
        let (out, _, _) = wait_settled_loop(
            &o,
            &reference,
            Duration::from_secs(60),
            Duration::from_secs(300),
            Duration::from_secs(2),
            10.0,
            || {
                let c = calls.fetch_add(1, Ordering::SeqCst);
                // Steadily adds 2 rows per poll (never stalls, never catches up within 300 s).
                let take = (10 + c * 2).min(450);
                let exp = partial_export(&reference, take);
                async move { Ok((exp, 0, Vec::new())) }
            },
        )
        .await?;
        assert_eq!(out.reason, SettleReason::Backlog);
        assert!((out.settle_secs - 300.0).abs() < 0.01);
        assert!(out.trace.len() >= 30);
        let first_missing = out.trace.first().map(|p| p.missing_rows).unwrap_or(0);
        let last_missing = out.trace.last().map(|p| p.missing_rows).unwrap_or(0);
        assert!(
            last_missing < first_missing && last_missing > 0,
            "expected backlog draining slowly: first={first_missing}, last={last_missing}"
        );
        Ok(())
    }
}
