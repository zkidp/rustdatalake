//! Thin Kafka-protocol helpers on top of `rskafka` (pure Rust; works with Redpanda and Kafka).
//! Every topic has exactly one partition (contract §3), so offset order is the total order.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use rskafka::{
    client::{
        Client, ClientBuilder,
        partition::{Compression, OffsetAt, PartitionClient, UnknownTopicHandling},
    },
    record::Record,
};
use tokio::sync::mpsc;

use crate::{FraudError, Result, contract::ALL_TOPICS};

#[derive(Clone)]
pub struct Broker {
    client: Arc<Client>,
}

impl Broker {
    pub async fn connect(bootstrap: &str) -> Result<Self> {
        let brokers = bootstrap
            .split(',')
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .collect();
        let client = ClientBuilder::new(brokers)
            .client_id("rdl-fraud")
            .build()
            .await?;
        Ok(Self {
            client: Arc::new(client),
        })
    }

    /// Connect, retrying until `timeout` elapses (used only while waiting for a broker to start).
    pub async fn connect_with_wait(bootstrap: &str, timeout: Duration) -> Result<Self> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match Self::connect(bootstrap).await {
                Ok(b) => return Ok(b),
                Err(e) if tokio::time::Instant::now() >= deadline => return Err(e),
                Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
            }
        }
    }

    /// Create the four contract topics with one partition each (idempotent).
    pub async fn ensure_topics(&self) -> Result<()> {
        let controller = self.client.controller_client()?;
        for topic in ALL_TOPICS {
            match controller.create_topic(topic, 1, 1, 10_000).await {
                Ok(()) => {}
                Err(e) if e.to_string().contains("TopicAlreadyExists") => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    pub async fn partition(&self, topic: &str) -> Result<PartitionClient> {
        Ok(self
            .client
            .partition_client(topic, 0, UnknownTopicHandling::Retry)
            .await?)
    }
}

pub fn record(key: String, value: Vec<u8>) -> Record {
    Record {
        key: Some(key.into_bytes()),
        value: Some(value),
        headers: BTreeMap::new(),
        timestamp: chrono::Utc::now(),
    }
}

/// Produce a batch and wait for the broker acknowledgement.
pub async fn produce(pc: &PartitionClient, records: Vec<Record>) -> Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    pc.produce(records, Compression::NoCompression).await?;
    Ok(())
}

/// Offset of the next record to be written (the high watermark).
pub async fn high_watermark(pc: &PartitionClient) -> Result<i64> {
    Ok(pc.get_offset(OffsetAt::Latest).await?)
}

/// One fetched record value with its offset.
pub struct Fetched {
    pub offset: i64,
    pub value: Vec<u8>,
}

/// Fetch records starting at `offset`; waits up to `max_wait_ms` when there is nothing new.
pub async fn fetch(
    pc: &PartitionClient,
    offset: i64,
    max_wait_ms: i32,
) -> Result<(Vec<Fetched>, i64)> {
    let (records, hw) = pc.fetch_records(offset, 1..8_000_000, max_wait_ms).await?;
    let out = records
        .into_iter()
        .filter(|r| r.offset >= offset)
        .map(|r| Fetched {
            offset: r.offset,
            value: r.record.value.unwrap_or_default(),
        })
        .collect();
    Ok((out, hw))
}

/// Read every record from offset 0 up to the current high watermark.
pub async fn read_all(pc: &PartitionClient) -> Result<Vec<Fetched>> {
    let end = high_watermark(pc).await?;
    let mut out = Vec::new();
    let mut next = 0;
    while next < end {
        let (batch, _) = fetch(pc, next, 500).await?;
        let Some(last) = batch.last().map(|f| f.offset) else {
            return Err(FraudError::Kafka(format!(
                "no records returned at offset {next} (high watermark {end})"
            )));
        };
        next = last + 1;
        out.extend(batch.into_iter().filter(|f| f.offset < end));
    }
    Ok(out)
}

/// Fire-and-forget producer: callers enqueue without waiting; a background task sends batches
/// in enqueue order (one in-flight request at a time, so order on the partition is preserved).
#[derive(Clone)]
pub struct AsyncProducer {
    tx: mpsc::UnboundedSender<Record>,
    /// Records enqueued but not yet acknowledged (or failed).
    pending: Arc<AtomicU64>,
}

impl AsyncProducer {
    pub fn spawn(pc: PartitionClient, max_batch: usize) -> (Self, tokio::task::JoinHandle<u64>) {
        let (tx, mut rx) = mpsc::unbounded_channel::<Record>();
        let pending = Arc::new(AtomicU64::new(0));
        let in_task = pending.clone();
        let join = tokio::spawn(async move {
            let mut failed = 0u64;
            while let Some(first) = rx.recv().await {
                let mut batch = vec![first];
                while batch.len() < max_batch {
                    match rx.try_recv() {
                        Ok(r) => batch.push(r),
                        Err(_) => break,
                    }
                }
                let n = batch.len() as u64;
                if let Err(e) = produce(&pc, batch).await {
                    failed += n;
                    tracing::warn!(error = %e, topic = pc.topic(), "async produce failed");
                }
                in_task.fetch_sub(n, Ordering::SeqCst);
            }
            failed
        });
        (Self { tx, pending }, join)
    }

    pub fn send(&self, key: String, value: Vec<u8>) {
        self.pending.fetch_add(1, Ordering::SeqCst);
        // The receiver lives until every sender is dropped.
        if self.tx.send(record(key, value)).is_err() {
            self.pending.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Records enqueued and not yet acknowledged by the broker (or given up on).
    pub fn pending(&self) -> u64 {
        self.pending.load(Ordering::SeqCst)
    }
}
