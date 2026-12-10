//! Decision service (`rdl bench fraud serve`): `POST /decide` with a `txn` body.
//!
//! 1. look up the 360 most recent buckets and the day's distinct-merchant count;
//! 2. merge windows and join the in-memory long-term profile;
//! 3. rules + score;
//! 4. enqueue the transaction (`txn`) and the decision (`decisions`) without waiting for acks;
//! 5. reply with the verdict, fired rules, score, bucket range and the merged features.
//!
//! `?dry_run=true` skips step 4 (offline decision check). Per-stage latencies are kept in
//! HdrHistograms and exposed under `/admin/*`.

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    routing::{get, post},
};
use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::{
    FraudError, Result,
    contract::{self, TOPIC_DECISIONS, TOPIC_TXN},
    event::{DecisionEvent, Txn, Verdict, now_ms},
    features::{BucketRange, WindowFeatures, merge_windows},
    history::Profiles,
    kafka::{AsyncProducer, Broker},
    results::{Percentiles, new_hist, record_us, write_hlog},
    rules::{RuleConfig, Scorer, decide},
    store::{AnyStore, FeatureStore},
    xgb::XgbModel,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DecideResponse {
    pub txn_id: i64,
    pub decision: Verdict,
    pub rules: Vec<String>,
    pub score: f64,
    pub bucket_from: i64,
    pub bucket_to: i64,
    pub features: WindowFeatures,
    pub timing_us: StageTiming,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageTiming {
    pub feature: u64,
    pub score: u64,
    pub produce: u64,
}

pub const STAGES: [&str; 4] = ["feature", "score", "produce", "total"];

struct Stats {
    hists: [Histogram<u64>; 4],
    errors: u64,
    since_ms: i64,
}

impl Stats {
    fn new() -> Self {
        Self {
            hists: [new_hist(), new_hist(), new_hist(), new_hist()],
            errors: 0,
            since_ms: now_ms(),
        }
    }
}

pub struct ServeState<S> {
    store: S,
    profiles: Profiles,
    scorer: Scorer,
    rules: RuleConfig,
    txn_out: Option<AsyncProducer>,
    dec_out: Option<AsyncProducer>,
    stats: Mutex<Stats>,
    results_dir: Option<PathBuf>,
    shutdown: Notify,
}

impl<S: FeatureStore> ServeState<S> {
    pub fn new(
        store: S,
        profiles: Profiles,
        scorer: Scorer,
        rules: RuleConfig,
        producers: Option<(AsyncProducer, AsyncProducer)>,
        results_dir: Option<PathBuf>,
    ) -> Self {
        let (txn_out, dec_out) = match producers {
            Some((t, d)) => (Some(t), Some(d)),
            None => (None, None),
        };
        Self {
            store,
            profiles,
            scorer,
            rules,
            txn_out,
            dec_out,
            stats: Mutex::new(Stats::new()),
            results_dir,
            shutdown: Notify::new(),
        }
    }

    /// Decide one transaction (shared by the HTTP handler and tests).
    pub async fn decide_txn(&self, txn: &Txn, dry_run: bool) -> Result<DecideResponse> {
        let t0 = Instant::now();
        let range = BucketRange::for_event(txn.event_time);
        let day = contract::day_start(txn.event_time);
        let fetched = self.store.fetch_w1(txn.account_id, range, day).await;
        let snap = match fetched {
            Ok(s) => s,
            Err(e) => {
                if let Ok(mut st) = self.stats.lock() {
                    st.errors += 1;
                }
                return Err(e);
            }
        };
        let t1 = Instant::now();
        let w = merge_windows(range, &snap);
        let profile = self.profiles.get(txn.account_id);
        let d = decide(txn, &w, profile, &self.scorer, &self.rules);
        let t2 = Instant::now();
        if !dry_run && let (Some(txn_out), Some(dec_out)) = (&self.txn_out, &self.dec_out) {
            let key = txn.account_id.to_string();
            txn_out.send(key.clone(), serde_json::to_vec(txn)?);
            let ev = DecisionEvent {
                txn_id: txn.txn_id,
                event_time: txn.event_time,
                account_id: txn.account_id,
                decision: d.decision,
                rules: d.rules.clone(),
                score: d.score,
                decided_at: now_ms(),
            };
            dec_out.send(key, serde_json::to_vec(&ev)?);
        }
        let t3 = Instant::now();
        let timing = StageTiming {
            feature: (t1 - t0).as_micros() as u64,
            score: (t2 - t1).as_micros() as u64,
            produce: (t3 - t2).as_micros() as u64,
        };
        if !dry_run && let Ok(mut st) = self.stats.lock() {
            record_us(&mut st.hists[0], timing.feature as i64);
            record_us(&mut st.hists[1], timing.score as i64);
            record_us(&mut st.hists[2], timing.produce as i64);
            record_us(&mut st.hists[3], (t3 - t0).as_micros() as i64);
        }
        Ok(DecideResponse {
            txn_id: txn.txn_id,
            decision: d.decision,
            rules: d.rules,
            score: d.score,
            bucket_from: range.from,
            bucket_to: range.to,
            features: w,
            timing_us: timing,
        })
    }

    fn stats_report(&self) -> StatsReport {
        match self.stats.lock() {
            Ok(st) => StatsReport {
                since_ms: st.since_ms,
                errors: st.errors,
                stages: STAGES
                    .iter()
                    .zip(st.hists.iter())
                    .map(|(n, h)| ((*n).to_owned(), Percentiles::of(h)))
                    .collect(),
            },
            Err(_) => StatsReport::default(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct StatsReport {
    pub since_ms: i64,
    pub errors: u64,
    pub stages: Vec<(String, Percentiles)>,
}

#[derive(Deserialize)]
struct DecideQuery {
    #[serde(default)]
    dry_run: bool,
}

#[derive(Deserialize)]
struct DumpQuery {
    prefix: String,
}

type Shared<S> = Arc<ServeState<S>>;

async fn h_decide<S: FeatureStore>(
    State(st): State<Shared<S>>,
    Query(q): Query<DecideQuery>,
    Json(txn): Json<Txn>,
) -> std::result::Result<Json<DecideResponse>, (StatusCode, String)> {
    st.decide_txn(&txn, q.dry_run)
        .await
        .map(Json)
        .map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))
}

async fn h_reset<S: FeatureStore>(State(st): State<Shared<S>>) -> StatusCode {
    if let Ok(mut s) = st.stats.lock() {
        *s = Stats::new();
    }
    StatusCode::NO_CONTENT
}

async fn h_stats<S: FeatureStore>(State(st): State<Shared<S>>) -> Json<StatsReport> {
    Json(st.stats_report())
}

fn safe_prefix(p: &str) -> bool {
    !p.is_empty()
        && p.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

async fn h_dump<S: FeatureStore>(
    State(st): State<Shared<S>>,
    Query(q): Query<DumpQuery>,
) -> std::result::Result<Json<StatsReport>, (StatusCode, String)> {
    let Some(dir) = &st.results_dir else {
        return Err((
            StatusCode::BAD_REQUEST,
            "service has no --results-dir".into(),
        ));
    };
    if !safe_prefix(&q.prefix) {
        return Err((StatusCode::BAD_REQUEST, "invalid prefix".into()));
    }
    let report = st.stats_report();
    let snapshot: Vec<Histogram<u64>> = match st.stats.lock() {
        Ok(s) => s.hists.to_vec(),
        Err(_) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "stats lock poisoned".into(),
            ));
        }
    };
    let dur = Duration::from_millis((now_ms() - report.since_ms).max(0) as u64);
    for (name, h) in STAGES.iter().zip(snapshot.iter()) {
        let path = dir.join(format!("{}_serve_{name}.hlog", q.prefix));
        write_hlog(&path, name, h, report.since_ms, dur)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    }
    Ok(Json(report))
}

/// Wait (up to 60 s) until every enqueued `txn` / `decisions` record has been acknowledged by
/// the broker. Returns the number still pending (0 on success).
async fn h_flush<S: FeatureStore>(State(st): State<Shared<S>>) -> Json<u64> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let pending = st.txn_out.as_ref().map_or(0, AsyncProducer::pending)
            + st.dec_out.as_ref().map_or(0, AsyncProducer::pending);
        if pending == 0 || Instant::now() >= deadline {
            return Json(pending);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn h_shutdown<S: FeatureStore>(State(st): State<Shared<S>>) -> StatusCode {
    st.shutdown.notify_waiters();
    StatusCode::NO_CONTENT
}

pub fn router<S: FeatureStore>(state: Shared<S>) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/decide", post(h_decide::<S>))
        .route("/admin/reset", post(h_reset::<S>))
        .route("/admin/stats", get(h_stats::<S>))
        .route("/admin/dump", post(h_dump::<S>))
        .route("/admin/flush", post(h_flush::<S>))
        .route("/admin/shutdown", post(h_shutdown::<S>))
        .with_state(state)
}

#[derive(Clone, Debug)]
pub struct ServeOptions {
    pub listen: SocketAddr,
    pub feature_store: String,
    pub store_pool: usize,
    /// Kafka bootstrap; `None` disables producing (only for tests / dry runs).
    pub broker: Option<String>,
    pub profiles_file: Option<PathBuf>,
    pub model_file: Option<PathBuf>,
    pub rules: RuleConfig,
    pub results_dir: Option<PathBuf>,
}

pub fn load_scorer(model: Option<&Path>) -> Result<Scorer> {
    match model {
        Some(p) => Ok(Scorer::Xgb(XgbModel::load(p)?)),
        None => Ok(Scorer::Logistic),
    }
}

/// Run until `POST /admin/shutdown` or Ctrl-C; flushes the producers before returning.
pub async fn run(opts: ServeOptions) -> Result<()> {
    let store = AnyStore::connect(&opts.feature_store, opts.store_pool).await?;
    let profiles = match &opts.profiles_file {
        Some(p) => Profiles::load(p)?,
        None => Profiles::default(),
    };
    let scorer = load_scorer(opts.model_file.as_deref())?;
    tracing::info!(
        profiles = profiles.len(),
        scorer = scorer.name(),
        "decision service starting"
    );
    let mut joins = Vec::new();
    let producers = match &opts.broker {
        Some(b) => {
            let broker = Broker::connect(b).await?;
            let (t, jt) = AsyncProducer::spawn(broker.partition(TOPIC_TXN).await?, 1_000);
            let (d, jd) = AsyncProducer::spawn(broker.partition(TOPIC_DECISIONS).await?, 1_000);
            joins.push(jt);
            joins.push(jd);
            Some((t, d))
        }
        None => None,
    };
    let state = Arc::new(ServeState::new(
        store,
        profiles,
        scorer,
        opts.rules,
        producers,
        opts.results_dir.clone(),
    ));
    let listener = tokio::net::TcpListener::bind(opts.listen)
        .await
        .map_err(|e| FraudError::io(format!("bind {}", opts.listen), e))?;
    let app = router(state.clone());
    let st = state.clone();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = st.shutdown.notified() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
        })
        .await
        .map_err(|e| FraudError::io("decision service", e))?;
    // Dropping the last state reference drops the producers' senders; the tasks then drain.
    drop(state);
    let mut failed = 0;
    for j in joins {
        failed += j.await.unwrap_or(0);
    }
    if failed > 0 {
        return Err(FraudError::Kafka(format!(
            "{failed} records failed to produce"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        reference::{AlertThresholds, RefState},
        store::MemoryStore,
    };

    #[tokio::test]
    async fn decides_from_store_features() -> Result<()> {
        let t0 = 1_765_238_400_000;
        let mut s = RefState::new(AlertThresholds::default());
        let mk = |id: i64, dt: i64| Txn {
            txn_id: id,
            event_time: t0 + dt,
            account_id: 42,
            merchant_id: id,
            category: "grocery_pos".into(),
            amount_cents: 1_000,
            city_id: 1,
            device_id: 1,
            channel: "pos".into(),
        };
        for i in 0..5 {
            s.apply_txn(&mk(i, i * 1_000));
        }
        let state = ServeState::new(
            MemoryStore::new(s),
            Profiles::default(),
            Scorer::Logistic,
            RuleConfig::default(),
            None,
            None,
        );
        let r = state.decide_txn(&mk(99, 6_000), false).await?;
        assert_eq!(r.decision, Verdict::Review);
        assert_eq!(r.rules, vec!["velocity_1m"]);
        assert_eq!(r.features.cnt_1m, 5);
        assert_eq!(r.bucket_to, t0);
        let report = state.stats_report();
        assert_eq!(report.stages[3].1.count, 1);
        // Dry runs are not recorded.
        state.decide_txn(&mk(100, 6_000), true).await?;
        assert_eq!(state.stats_report().stages[3].1.count, 1);
        Ok(())
    }
}

#[cfg(test)]
mod json_round_trip {
    use super::*;

    /// The offline decision check compares scores bit for bit after a JSON round trip, so
    /// serde_json must parse floats exactly (`float_roundtrip` feature).
    #[test]
    fn scores_survive_json_round_trip() -> Result<()> {
        for s in [
            0.9999999993526307_f64,
            0.009192676795596435,
            0.24172286109788094,
            1e-300,
            0.1 + 0.2,
        ] {
            let text = serde_json::to_string(&s)?;
            let back: f64 = serde_json::from_str(&text)?;
            assert_eq!(back.to_bits(), s.to_bits(), "{text}");
        }
        Ok(())
    }
}
