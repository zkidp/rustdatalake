//! Open-loop load generator (`rdl bench fraud load`).
//!
//! W1: every transaction is due at a scheduled offset; it is sent at that time regardless of
//! outstanding requests, and its latency is measured from the **scheduled** time (no
//! coordinated omission). Slow or failed requests are recorded as they are, never retried.
//! W2: transfers are produced straight to the `transfer` topic; alerts are consumed from
//! `alerts` and their latency is `arrival - actual send time of the trigger transfer`.

use std::{
    collections::HashMap,
    future::Future,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};

use crate::{
    FraudError, Result,
    contract::{self, TOPIC_ALERTS, TOPIC_TRANSFER},
    event::{Alert, AlertRule, Label, Scheduled, Transfer, Txn, Verdict, now_ms, now_us},
    kafka::{self, Broker},
    results::{
        AlertRow, DetectionRow, FreshnessRow, LatencyRow, Percentiles, RowKey, new_hist, record_us,
        write_hlog, write_json,
    },
    serve::DecideResponse,
    source::{self, DatasetPaths, SourceKind, SyntheticConfig, synthetic},
    store::{AnyStore, FeatureStore},
};

/// Time since the run start. Implemented on tokio's clock, so tests can pause and advance it.
#[derive(Clone, Copy)]
pub struct RunClock {
    start: tokio::time::Instant,
}

impl RunClock {
    pub fn new(start: tokio::time::Instant) -> Self {
        Self { start }
    }

    pub fn now_us(&self) -> u64 {
        tokio::time::Instant::now()
            .saturating_duration_since(self.start)
            .as_micros() as u64
    }

    pub async fn sleep_until(&self, offset_us: u64) {
        tokio::time::sleep_until(self.start + Duration::from_micros(offset_us)).await;
    }
}

/// Drive an open-loop schedule: each item is handed to `send` at its offset (or immediately if
/// the dispatcher is behind) and runs concurrently with every other item. Returns how far behind
/// schedule the dispatcher fell at worst (µs).
pub async fn open_loop<E, F, Fut>(
    clock: RunClock,
    events: impl Iterator<Item = Scheduled<E>>,
    inflight: Arc<AtomicU64>,
    send: F,
) -> u64
where
    F: Fn(Scheduled<E>) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let mut worst_lag = 0;
    for ev in events {
        if clock.now_us() < ev.offset_us {
            clock.sleep_until(ev.offset_us).await;
        }
        worst_lag = worst_lag.max(clock.now_us().saturating_sub(ev.offset_us));
        inflight.fetch_add(1, Ordering::SeqCst);
        let fut = send(ev);
        let inflight = inflight.clone();
        tokio::spawn(async move {
            fut.await;
            inflight.fetch_sub(1, Ordering::SeqCst);
        });
    }
    worst_lag
}

/// Latency of a request measured from its scheduled send time.
pub fn latency_from_schedule_us(scheduled_offset_us: u64, completed_offset_us: u64) -> i64 {
    completed_offset_us as i64 - scheduled_offset_us as i64
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkloadKind {
    W1,
    W2,
}

impl WorkloadKind {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "w1" => Ok(Self::W1),
            "w2" => Ok(Self::W2),
            other => Err(FraudError::Config(format!(
                "unknown workload {other:?} (w1 | w2)"
            ))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::W1 => "w1",
            Self::W2 => "w2",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LoadOptions {
    pub group: String,
    pub workload: WorkloadKind,
    pub source: SourceKind,
    pub rate: u32,
    pub warmup_secs: u64,
    pub measure_secs: u64,
    /// Decision service base URL (W1), e.g. `http://127.0.0.1:18080`.
    pub target: String,
    pub broker: String,
    pub feature_store: String,
    pub results_dir: PathBuf,
    pub synthetic: SyntheticConfig,
    pub datasets: DatasetPaths,
    pub probe_accounts: u32,
    pub probe_interval_ms: u64,
    pub probe_poll_ms: u64,
    pub probe_timeout_ms: u64,
    pub request_timeout_ms: u64,
    pub alert_drain_secs: u64,
}

/// Everything one load run measured; also saved as `load_result.json` in the tier directory.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LoadResult {
    pub run_start_ms: i64,
    pub measure_start_ms: i64,
    pub measure_end_ms: i64,
    pub sent: u64,
    pub completed: u64,
    pub errors: u64,
    pub worst_dispatch_lag_ms: f64,
    pub latency: Vec<LatencyRow>,
    pub freshness: Option<FreshnessRow>,
    pub detection: Vec<DetectionRow>,
    pub alerts: Vec<AlertRow>,
}

impl LoadResult {
    pub fn achieved_rate(&self) -> f64 {
        let secs = (self.measure_end_ms - self.measure_start_ms) as f64 / 1000.0;
        if secs > 0.0 {
            self.completed as f64 / secs
        } else {
            0.0
        }
    }
}

fn row_key(o: &LoadOptions) -> RowKey {
    RowKey {
        group: o.group.clone(),
        workload: o.workload.as_str().into(),
        source: o.source.as_str().into(),
        rate: o.rate,
    }
}

pub fn tag(o: &LoadOptions) -> String {
    format!(
        "{}_{}_{}_{}",
        o.group,
        o.workload.as_str(),
        o.source.as_str(),
        o.rate
    )
}

pub async fn run(o: &LoadOptions) -> Result<LoadResult> {
    std::fs::create_dir_all(&o.results_dir).map_err(|e| FraudError::io(&o.results_dir, e))?;
    let result = match o.workload {
        WorkloadKind::W1 => run_w1(o).await?,
        WorkloadKind::W2 => run_w2(o).await?,
    };
    write_json(&o.results_dir.join("load_result.json"), &result)?;
    Ok(result)
}

struct W1Collect {
    measured: Histogram<u64>,
    errors: u64,
    completed: u64,
    sent: u64,
    /// fraud_type → (txns, flagged)
    by_type: HashMap<String, (u64, u64)>,
    burst_missed: u64,
    burst_seen_sum: f64,
    burst_seen_n: u64,
}

fn write_labels(path: &std::path::Path, labels: &[Label]) -> Result<()> {
    let mut w = csv::Writer::from_path(path)?;
    for l in labels {
        w.serialize(l)?;
    }
    w.flush().map_err(|e| FraudError::io(path, e))
}

async fn run_w1(o: &LoadOptions) -> Result<LoadResult> {
    let duration_us = (o.warmup_secs + o.measure_secs) * 1_000_000;
    let warmup_us = o.warmup_secs * 1_000_000;
    let events = source::w1_stream(
        o.source,
        &o.synthetic,
        &o.datasets,
        f64::from(o.rate),
        duration_us,
    )?;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_millis(o.request_timeout_ms))
        .pool_max_idle_per_host(4_096)
        .tcp_nodelay(true)
        .build()?;
    let store = AnyStore::connect(&o.feature_store, 2).await?;
    let decide_url = format!("{}/decide", o.target.trim_end_matches('/'));

    // Start on a whole second, at least 1 s from now, so event times are easy to read.
    let lead_ms = 2_000 - now_ms().rem_euclid(1_000);
    let run_start_ms = now_ms() + lead_ms;
    let clock = RunClock::new(tokio::time::Instant::now() + Duration::from_millis(lead_ms as u64));
    let collect = Arc::new(Mutex::new(W1Collect {
        measured: new_hist(),
        errors: 0,
        completed: 0,
        sent: 0,
        by_type: HashMap::new(),
        burst_missed: 0,
        burst_seen_sum: 0.0,
        burst_seen_n: 0,
    }));
    let fraud_labels = Arc::new(Mutex::new(Vec::<Label>::new()));
    let inflight = Arc::new(AtomicU64::new(0));

    // Reset the service histograms at the end of warmup.
    {
        let http = http.clone();
        let url = format!("{}/admin/reset", o.target.trim_end_matches('/'));
        tokio::spawn(async move {
            clock.sleep_until(warmup_us).await;
            if let Err(e) = http.post(&url).send().await {
                tracing::warn!(error = %e, "could not reset decision-service stats");
            }
        });
    }

    let probe_stop = Arc::new(AtomicBool::new(false));
    let probe_task = tokio::spawn(probe_loop(
        clock,
        run_start_ms,
        warmup_us,
        http.clone(),
        decide_url.clone(),
        store,
        o.clone(),
        probe_stop.clone(),
    ));

    let worst = {
        let collect = collect.clone();
        let fraud_labels = fraud_labels.clone();
        open_loop(
            clock,
            events,
            inflight.clone(),
            move |mut s: Scheduled<Txn>| {
                s.event.event_time = run_start_ms + (s.offset_us / 1000) as i64;
                let http = http.clone();
                let url = decide_url.clone();
                let collect = collect.clone();
                let fraud_labels = fraud_labels.clone();
                async move {
                    let measured = s.offset_us >= warmup_us;
                    let resp = http.post(&url).json(&s.event).send().await;
                    let parsed: Option<DecideResponse> = match resp {
                        Ok(r) if r.status().is_success() => r.json().await.ok(),
                        _ => None,
                    };
                    let lat = latency_from_schedule_us(s.offset_us, clock.now_us());
                    let Ok(mut c) = collect.lock() else { return };
                    if !measured {
                        return;
                    }
                    c.sent += 1;
                    match &parsed {
                        Some(d) => {
                            c.completed += 1;
                            record_us(&mut c.measured, lat);
                            let flagged = d.decision != Verdict::Approve;
                            let e = c.by_type.entry(s.label.fraud_type.clone()).or_default();
                            e.0 += 1;
                            e.1 += u64::from(flagged);
                            if s.label.fraud_type == "burst" && s.label.step >= 1 {
                                let k = s.label.step;
                                c.burst_seen_sum += d.features.cnt_1m.min(k) as f64 / k as f64;
                                c.burst_seen_n += 1;
                                if k >= 5 && !flagged {
                                    c.burst_missed += 1;
                                }
                            }
                        }
                        None => {
                            c.errors += 1;
                            // A failed or timed-out request still counts with its latency.
                            record_us(&mut c.measured, lat);
                        }
                    }
                    drop(c);
                    if s.label.is_fraud
                        && let Ok(mut l) = fraud_labels.lock()
                    {
                        l.push(s.label.clone());
                    }
                }
            },
        )
        .await
    };
    let measure_end_us = clock.now_us();
    // Wait for outstanding requests (bounded by the client timeout).
    let deadline =
        tokio::time::Instant::now() + Duration::from_millis(o.request_timeout_ms + 5_000);
    while inflight.load(Ordering::SeqCst) > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    probe_stop.store(true, Ordering::SeqCst);
    let (probe_hist, probes, probe_timeouts) = probe_task
        .await
        .map_err(|e| FraudError::Data(format!("probe task failed: {e}")))?;

    let key = row_key(o);
    let tag = tag(o);
    let c = collect
        .lock()
        .map_err(|_| FraudError::Data("collector lock poisoned".into()))?;
    let measure_start_ms = run_start_ms + (warmup_us / 1000) as i64;
    let measure_end_ms = run_start_ms + (measure_end_us / 1000) as i64;
    let dur = Duration::from_millis((measure_end_ms - measure_start_ms).max(0) as u64);
    write_hlog(
        &o.results_dir.join(format!("{tag}_client.hlog")),
        "client",
        &c.measured,
        measure_start_ms,
        dur,
    )?;
    write_hlog(
        &o.results_dir.join(format!("{tag}_freshness.hlog")),
        "freshness",
        &probe_hist,
        measure_start_ms,
        dur,
    )?;
    if let Ok(l) = fraud_labels.lock() {
        write_labels(&o.results_dir.join("labels_fraud.csv"), &l)?;
    }

    let p = Percentiles::of(&probe_hist);
    let mut detection: Vec<DetectionRow> = c
        .by_type
        .iter()
        .map(|(t, (n, f))| DetectionRow {
            group: key.group.clone(),
            source: key.source.clone(),
            rate: key.rate,
            fraud_type: t.clone(),
            txns: *n,
            flagged: *f,
            recall: if *n > 0 { *f as f64 / *n as f64 } else { 0.0 },
            missed_should_flag: if t == "burst" { c.burst_missed } else { 0 },
            mean_seen_ratio: if t == "burst" && c.burst_seen_n > 0 {
                c.burst_seen_sum / c.burst_seen_n as f64
            } else {
                0.0
            },
        })
        .collect();
    detection.sort_by(|a, b| a.fraud_type.cmp(&b.fraud_type));
    Ok(LoadResult {
        run_start_ms,
        measure_start_ms,
        measure_end_ms,
        sent: c.sent,
        completed: c.completed,
        errors: c.errors,
        worst_dispatch_lag_ms: worst as f64 / 1000.0,
        latency: vec![LatencyRow::new(
            &key,
            "client",
            &Percentiles::of(&c.measured),
            c.errors,
        )],
        freshness: Some(FreshnessRow {
            group: key.group.clone(),
            source: key.source.clone(),
            rate: key.rate,
            probes,
            timeouts: probe_timeouts,
            p50_ms: p.p50_ms,
            p95_ms: p.p95_ms,
            p99_ms: p.p99_ms,
            max_ms: p.max_ms,
        }),
        detection,
        alerts: Vec::new(),
    })
}

/// One probe per interval: send a transaction for a reserved account through the decision
/// service, then poll the store until that account's current bucket shows it.
#[allow(clippy::too_many_arguments)]
async fn probe_loop(
    clock: RunClock,
    run_start_ms: i64,
    warmup_us: u64,
    http: reqwest::Client,
    decide_url: String,
    store: AnyStore,
    o: LoadOptions,
    stop: Arc<AtomicBool>,
) -> (Histogram<u64>, u64, u64) {
    let hist = Arc::new(Mutex::new(new_hist()));
    let counts = Arc::new(Mutex::new((0u64, 0u64)));
    let mut tasks = Vec::new();
    let mut i: i64 = 0;
    let accounts = i64::from(o.probe_accounts.max(1));
    let total_us = (o.warmup_secs + o.measure_secs) * 1_000_000;
    loop {
        let at_us = (i as u64) * o.probe_interval_ms.max(1) * 1_000 + 500_000;
        if at_us >= total_us || stop.load(Ordering::SeqCst) {
            break;
        }
        clock.sleep_until(at_us).await;
        let account = synthetic::PROBE_ACCOUNT_BASE + (i % accounts);
        let event_time = run_start_ms + (at_us / 1000) as i64;
        let txn = Txn {
            txn_id: synthetic::PROBE_TXN_ID_BASE + i,
            event_time,
            account_id: account,
            merchant_id: 1,
            category: "grocery_pos".into(),
            amount_cents: 1_000,
            city_id: 0,
            device_id: account * 4,
            channel: "pos".into(),
        };
        let (http, url, store, hist, counts) = (
            http.clone(),
            decide_url.clone(),
            store.clone(),
            hist.clone(),
            counts.clone(),
        );
        let (poll, timeout) = (o.probe_poll_ms.max(1), o.probe_timeout_ms);
        let measured = at_us >= warmup_us;
        tasks.push(tokio::spawn(async move {
            let bucket = contract::bucket_start(event_time);
            let before = store.probe_cnt(txn.account_id, bucket).await.unwrap_or(0);
            let sent_at = tokio::time::Instant::now();
            if http.post(&url).json(&txn).send().await.is_err() {
                return;
            }
            let deadline = sent_at + Duration::from_millis(timeout);
            let mut seen = false;
            while tokio::time::Instant::now() < deadline {
                if let Ok(n) = store.probe_cnt(txn.account_id, bucket).await
                    && n > before
                {
                    seen = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(poll)).await;
            }
            if !measured {
                return;
            }
            let fresh_us = sent_at.elapsed().as_micros() as i64;
            if let (Ok(mut h), Ok(mut c)) = (hist.lock(), counts.lock()) {
                c.0 += 1;
                if seen {
                    record_us(&mut h, fresh_us);
                } else {
                    c.1 += 1;
                    record_us(&mut h, (timeout * 1_000) as i64);
                }
            }
        }));
        i += 1;
    }
    for t in tasks {
        let _ = t.await;
    }
    let h = hist
        .lock()
        .map(|h| h.clone())
        .unwrap_or_else(|_| new_hist());
    let (n, to) = counts.lock().map(|c| *c).unwrap_or((0, 0));
    (h, n, to)
}

async fn run_w2(o: &LoadOptions) -> Result<LoadResult> {
    let duration_us = (o.warmup_secs + o.measure_secs) * 1_000_000;
    let warmup_us = o.warmup_secs * 1_000_000;
    let events = source::w2_stream(
        o.source,
        &o.synthetic,
        &o.datasets,
        f64::from(o.rate),
        duration_us,
    )?;
    let broker = Broker::connect(&o.broker).await?;
    let out = broker.partition(TOPIC_TRANSFER).await?;
    let alerts_pc = broker.partition(TOPIC_ALERTS).await?;
    let alert_start = kafka::high_watermark(&alerts_pc).await?;

    let lead_ms = 2_000 - now_ms().rem_euclid(1_000);
    let run_start_ms = now_ms() + lead_ms;
    let clock = RunClock::new(tokio::time::Instant::now() + Duration::from_millis(lead_ms as u64));

    // transfer_id → (actual send time µs, measured?)
    let sent_at: Arc<Mutex<HashMap<i64, (i64, bool)>>> = Arc::new(Mutex::new(HashMap::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let consumer = tokio::spawn(consume_alerts(
        alerts_pc,
        alert_start,
        sent_at.clone(),
        stop.clone(),
    ));

    let mut labels: Vec<Label> = Vec::new();
    let mut transfers: Vec<(i64, i64, i64, Label)> = Vec::new(); // (from, to, day, label) of fraud
    let (mut sent, mut errors, mut worst) = (0u64, 0u64, 0u64);
    let mut batch: Vec<(Scheduled<Transfer>, Vec<u8>)> = Vec::new();
    let mut events = events.peekable();
    while let Some(mut s) = events.next() {
        if clock.now_us() < s.offset_us {
            clock.sleep_until(s.offset_us).await;
        }
        worst = worst.max(clock.now_us().saturating_sub(s.offset_us));
        s.event.event_time = run_start_ms + (s.offset_us / 1000) as i64;
        let bytes = serde_json::to_vec(&s.event)?;
        batch.push((s, bytes));
        let next_due = events.peek().is_some_and(|n| n.offset_us <= clock.now_us());
        if batch.len() >= 500 || !next_due {
            let records = batch
                .iter()
                .map(|(s, b)| kafka::record(s.event.from_account.to_string(), b.clone()))
                .collect();
            // Record the send time before producing: an engine may emit the alert before the
            // produce call returns.
            let now = now_us();
            if let Ok(mut m) = sent_at.lock() {
                for (s, _) in &batch {
                    m.insert(s.event.transfer_id, (now, s.offset_us >= warmup_us));
                }
            }
            let ok = kafka::produce(&out, records).await.is_ok();
            for (s, _) in batch.drain(..) {
                if s.offset_us >= warmup_us {
                    sent += 1;
                    if !ok {
                        errors += 1;
                    }
                }
                if s.label.is_fraud {
                    transfers.push((
                        s.event.from_account,
                        s.event.to_account,
                        contract::day_start(s.event.event_time),
                        s.label.clone(),
                    ));
                    labels.push(s.label);
                }
            }
        }
    }
    let measure_end_us = clock.now_us();
    tokio::time::sleep(Duration::from_secs(o.alert_drain_secs)).await;
    stop.store(true, Ordering::SeqCst);
    let (per_rule, unmatched, all_alerts) = consumer
        .await
        .map_err(|e| FraudError::Data(format!("alert consumer failed: {e}")))??;

    let key = row_key(o);
    let tag = tag(o);
    let measure_start_ms = run_start_ms + (warmup_us / 1000) as i64;
    let measure_end_ms = run_start_ms + (measure_end_us / 1000) as i64;
    let dur = Duration::from_millis((measure_end_ms - measure_start_ms).max(0) as u64);
    let mut alerts = Vec::new();
    for rule in AlertRule::ALL {
        let h = per_rule.get(&rule).cloned().unwrap_or_else(new_hist);
        write_hlog(
            &o.results_dir
                .join(format!("{tag}_alert_{}.hlog", rule.as_str())),
            rule.as_str(),
            &h,
            measure_start_ms,
            dur,
        )?;
        let p = Percentiles::of(&h);
        alerts.push(AlertRow {
            group: key.group.clone(),
            source: key.source.clone(),
            rate: key.rate,
            rule: rule.as_str().into(),
            alerts: p.count,
            unmatched: unmatched.get(&rule).copied().unwrap_or(0),
            p50_ms: p.p50_ms,
            p95_ms: p.p95_ms,
            p99_ms: p.p99_ms,
            max_ms: p.max_ms,
        });
    }
    write_labels(&o.results_dir.join("labels_fraud.csv"), &labels)?;

    // Label recall: a labeled transfer is "flagged" when its sender or receiver got any alert
    // on that day.
    let alerted: std::collections::HashSet<(i64, i64)> =
        all_alerts.iter().map(|a| (a.account_id, a.day)).collect();
    let mut by_type: HashMap<String, (u64, u64)> = HashMap::new();
    for (from, to, day, l) in &transfers {
        let e = by_type.entry(l.fraud_type.clone()).or_default();
        e.0 += 1;
        e.1 += u64::from(alerted.contains(&(*from, *day)) || alerted.contains(&(*to, *day)));
    }
    let mut detection: Vec<DetectionRow> = by_type
        .into_iter()
        .map(|(t, (n, f))| DetectionRow {
            group: key.group.clone(),
            source: key.source.clone(),
            rate: key.rate,
            fraud_type: t,
            txns: n,
            flagged: f,
            recall: if n > 0 { f as f64 / n as f64 } else { 0.0 },
            missed_should_flag: 0,
            mean_seen_ratio: 0.0,
        })
        .collect();
    detection.sort_by(|a, b| a.fraud_type.cmp(&b.fraud_type));

    Ok(LoadResult {
        run_start_ms,
        measure_start_ms,
        measure_end_ms,
        sent,
        completed: sent - errors,
        errors,
        worst_dispatch_lag_ms: worst as f64 / 1000.0,
        latency: Vec::new(),
        freshness: None,
        detection,
        alerts,
    })
}

type AlertStats = (
    HashMap<AlertRule, Histogram<u64>>,
    HashMap<AlertRule, u64>,
    Vec<Alert>,
);

async fn consume_alerts(
    pc: rskafka::client::partition::PartitionClient,
    start: i64,
    sent_at: Arc<Mutex<HashMap<i64, (i64, bool)>>>,
    stop: Arc<AtomicBool>,
) -> Result<AlertStats> {
    let mut hists: HashMap<AlertRule, Histogram<u64>> = HashMap::new();
    let mut unmatched: HashMap<AlertRule, u64> = HashMap::new();
    let mut all = Vec::new();
    let mut next = start;
    while !stop.load(Ordering::SeqCst) {
        let (batch, _) = kafka::fetch(&pc, next, 100).await?;
        let arrival = now_us();
        for f in batch {
            next = f.offset + 1;
            let alert: Alert = serde_json::from_slice(&f.value).map_err(|e| {
                FraudError::Data(format!("alert at offset {} is not valid: {e}", f.offset))
            })?;
            let sent = sent_at
                .lock()
                .ok()
                .and_then(|m| m.get(&alert.trigger_transfer_id).copied());
            match sent {
                Some((t, true)) => {
                    let h = hists.entry(alert.rule).or_insert_with(new_hist);
                    record_us(h, arrival - t);
                }
                Some((_, false)) => {} // trigger sent during warmup
                None => *unmatched.entry(alert.rule).or_default() += 1,
            }
            all.push(alert);
        }
    }
    Ok((hists, unmatched, all))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Label;

    fn sched(offset_us: u64) -> Scheduled<u32> {
        Scheduled {
            offset_us,
            event: 0,
            label: Label::normal(0),
        }
    }

    /// A single-server queue that takes 100 ms per request, fed at 20 requests/s (one per
    /// 50 ms): the open loop keeps sending on schedule and latency measured from the schedule
    /// grows by 50 ms per request, which a closed loop (or timing from the actual send) hides.
    #[tokio::test(start_paused = true)]
    async fn open_loop_measures_queueing_from_schedule() {
        let clock = RunClock::new(tokio::time::Instant::now());
        let server = Arc::new(tokio::sync::Semaphore::new(1));
        let lat = Arc::new(Mutex::new(Vec::new()));
        let inflight = Arc::new(AtomicU64::new(0));
        let sent_at = Arc::new(Mutex::new(Vec::new()));
        let events = (0..10u64).map(|i| sched(i * 50_000));
        let worst = {
            let (server, lat, sent_at) = (server.clone(), lat.clone(), sent_at.clone());
            open_loop(clock, events, inflight.clone(), move |s| {
                let (server, lat, sent_at) = (server.clone(), lat.clone(), sent_at.clone());
                if let Ok(mut v) = sent_at.lock() {
                    v.push(clock.now_us());
                }
                async move {
                    if let Ok(_permit) = server.acquire().await {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    let l = latency_from_schedule_us(s.offset_us, clock.now_us());
                    if let Ok(mut v) = lat.lock() {
                        v.push(l);
                    }
                }
            })
            .await
        };
        while inflight.load(Ordering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Dispatch stayed on schedule.
        assert_eq!(worst, 0);
        let sends = sent_at.lock().map(|v| v.clone()).unwrap_or_default();
        assert_eq!(sends, (0..10).map(|i| i * 50_000).collect::<Vec<_>>());
        let mut l = lat.lock().map(|v| v.clone()).unwrap_or_default();
        l.sort_unstable();
        // i-th request completes at (i+1)*100 ms, scheduled at i*50 ms → latency 100+50i ms.
        let expected: Vec<i64> = (0..10).map(|i| 100_000 + 50_000 * i).collect();
        assert_eq!(l, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn late_dispatch_is_reported() {
        let clock = RunClock::new(tokio::time::Instant::now());
        tokio::time::sleep(Duration::from_millis(30)).await;
        let inflight = Arc::new(AtomicU64::new(0));
        let worst = open_loop(
            clock,
            [sched(0), sched(10_000)].into_iter(),
            inflight,
            |_| async {},
        )
        .await;
        assert_eq!(worst, 30_000);
    }
}
