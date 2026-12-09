//! Built-in engine of the `ref` group (`rdl bench fraud ref-engine`): consumes `txn` and
//! `transfer` with the reference implementation and writes the contract's Redis keys and
//! `alerts` records. It shows the harness end to end and is the latency floor (no real engine).

use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use rskafka::client::partition::PartitionClient;

use crate::{
    FraudError, Result,
    contract::{self, TOPIC_ALERTS, TOPIC_TRANSFER, TOPIC_TXN},
    event::{Transfer, Txn},
    kafka::{self, Broker},
    reference::{AlertThresholds, RefState},
    store::{RedisStore, redis_upsert},
};

#[derive(Clone, Debug)]
pub struct RefEngineOptions {
    pub broker: String,
    pub redis_url: String,
    pub thresholds: AlertThresholds,
    pub max_wait_ms: i32,
}

pub async fn run(o: RefEngineOptions, stop: Arc<AtomicBool>) -> Result<()> {
    let broker = Broker::connect(&o.broker).await?;
    let redis = RedisStore::connect(&o.redis_url, 2).await?;
    let w1 = tokio::spawn(run_w1(
        broker.partition(TOPIC_TXN).await?,
        redis.clone(),
        o.thresholds,
        o.max_wait_ms,
        stop.clone(),
    ));
    let w2 = tokio::spawn(run_w2(
        broker.partition(TOPIC_TRANSFER).await?,
        broker.partition(TOPIC_ALERTS).await?,
        redis,
        o.thresholds,
        o.max_wait_ms,
        stop,
    ));
    let (a, b) = tokio::join!(w1, w2);
    a.map_err(|e| FraudError::Data(format!("w1 task: {e}")))??;
    b.map_err(|e| FraudError::Data(format!("w2 task: {e}")))??;
    Ok(())
}

async fn run_w1(
    pc: PartitionClient,
    redis: RedisStore,
    th: AlertThresholds,
    wait: i32,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let mut state = RefState::new(th);
    let mut next = 0;
    let mut con = redis.conn();
    while !stop.load(Ordering::SeqCst) {
        let (batch, _) = kafka::fetch(&pc, next, wait).await?;
        if batch.is_empty() {
            continue;
        }
        let mut buckets = BTreeSet::new();
        let mut days = BTreeSet::new();
        for f in batch {
            next = f.offset + 1;
            let t: Txn = serde_json::from_slice(&f.value)
                .map_err(|e| FraudError::Data(format!("txn offset {}: {e}", f.offset)))?;
            if let Some(touch) = state.apply_txn(&t) {
                buckets.insert(touch.bucket);
                days.insert(touch.day);
            }
        }
        let mut items = Vec::with_capacity(buckets.len() + days.len() + 1);
        for (a, b) in buckets {
            if let Some(row) = state.w1_bucket(a, b) {
                items.push((
                    contract::w1_bucket_key(a, b),
                    serde_json::to_string(row)?,
                    contract::TTL_W1_BUCKET_SECS,
                ));
            }
        }
        for (a, d) in days {
            if let Some(row) = state.w1_day(a, d) {
                items.push((
                    contract::w1_day_key(a, d),
                    serde_json::to_string(&row)?,
                    contract::TTL_W1_DAY_SECS,
                ));
            }
        }
        items.push((
            contract::late_dropped_key("w1"),
            state.w1_late().to_string(),
            contract::TTL_W1_DAY_SECS,
        ));
        redis_upsert(&mut con, &items).await?;
    }
    Ok(())
}

async fn run_w2(
    pc: PartitionClient,
    alerts: PartitionClient,
    redis: RedisStore,
    th: AlertThresholds,
    wait: i32,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let mut state = RefState::new(th);
    let mut next = 0;
    let mut con = redis.conn();
    while !stop.load(Ordering::SeqCst) {
        let (batch, _) = kafka::fetch(&pc, next, wait).await?;
        if batch.is_empty() {
            continue;
        }
        let mut buckets = BTreeSet::new();
        let mut days = BTreeSet::new();
        let mut fired = Vec::new();
        for f in batch {
            next = f.offset + 1;
            let t: Transfer = serde_json::from_slice(&f.value)
                .map_err(|e| FraudError::Data(format!("transfer offset {}: {e}", f.offset)))?;
            if let Some(touch) = state.apply_transfer(&t) {
                buckets.extend(touch.buckets);
                days.extend(touch.days);
                fired.extend(touch.alerts);
            }
        }
        // Alerts first: they are the latency-critical output.
        let records = fired
            .iter()
            .map(|a| {
                Ok(kafka::record(
                    a.account_id.to_string(),
                    serde_json::to_vec(a)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        kafka::produce(&alerts, records).await?;
        let mut items = Vec::with_capacity(buckets.len() + days.len() + 1);
        for (a, h) in buckets {
            if let Some(row) = state.w2_bucket(a, h) {
                items.push((
                    contract::w2_bucket_key(a, h),
                    serde_json::to_string(row)?,
                    contract::TTL_W2_BUCKET_SECS,
                ));
            }
        }
        for (a, d) in days {
            if let Some(row) = state.w2_day(a, d) {
                items.push((
                    contract::w2_day_key(a, d),
                    serde_json::to_string(&row)?,
                    contract::TTL_W2_DAY_SECS,
                ));
            }
        }
        items.push((
            contract::late_dropped_key("w2"),
            state.w2_late().to_string(),
            contract::TTL_W2_DAY_SECS,
        ));
        redis_upsert(&mut con, &items).await?;
    }
    Ok(())
}
