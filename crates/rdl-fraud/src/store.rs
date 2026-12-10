//! Online feature stores: Redis (R/redis, J, F, ref) and PostgreSQL protocol (R/direct, i.e.
//! RisingWave materialized views). Both implement [`FeatureStore`]; tests use [`MemoryStore`].

use std::{
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use redis::aio::MultiplexedConnection;
use serde_json::Value;
use tokio_postgres::{NoTls, Statement};

use crate::{
    FraudError, Result,
    contract::{self, BUCKET_MS},
    features::{BucketRange, W1Snapshot},
    reference::{RefState, W1BucketRow, W1DayRow, W2BucketRow, W2DayRow},
};

/// Everything an engine materialized, as exported by the checker.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoreExport {
    pub w1_buckets: Vec<W1BucketRow>,
    pub w1_days: Vec<W1DayRow>,
    pub w2_buckets: Vec<W2BucketRow>,
    pub w2_days: Vec<W2DayRow>,
}

impl StoreExport {
    pub fn sort(&mut self) {
        self.w1_buckets.sort();
        self.w1_days.sort();
        self.w2_buckets.sort();
        self.w2_days.sort();
    }

    /// Cheap fingerprint used to detect that the store stopped changing.
    pub fn fingerprint(&self) -> (usize, usize, usize, usize, i64, i64) {
        (
            self.w1_buckets.len(),
            self.w1_days.len(),
            self.w2_buckets.len(),
            self.w2_days.len(),
            self.w1_buckets.iter().map(|r| r.cnt).sum(),
            self.w2_buckets.iter().map(|r| r.out_cnt).sum(),
        )
    }
}

pub trait FeatureStore: Send + Sync + 'static {
    /// Buckets of `account_id` with `bucket_start` in `[range.from, range.to]` plus the
    /// distinct-merchant count of `day`.
    fn fetch_w1(
        &self,
        account_id: i64,
        range: BucketRange,
        day: i64,
    ) -> impl Future<Output = Result<W1Snapshot>> + Send;

    /// `cnt` of one bucket (0 when absent); used by the freshness probe.
    fn probe_cnt(
        &self,
        account_id: i64,
        bucket_start: i64,
    ) -> impl Future<Output = Result<i64>> + Send;

    /// Full export for the consistency check.
    fn export(&self) -> impl Future<Output = Result<StoreExport>> + Send;

    /// Engine-reported late-event count for `w1` / `w2`, when the engine publishes one.
    fn late_dropped(&self, workload: &str) -> impl Future<Output = Result<Option<i64>>> + Send;
}

/// In-memory store backed by the reference state (unit tests, offline checks).
#[derive(Clone)]
pub struct MemoryStore {
    pub state: Arc<Mutex<RefState>>,
}

impl MemoryStore {
    pub fn new(state: RefState) -> Self {
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    fn with<T>(&self, f: impl FnOnce(&RefState) -> T) -> Result<T> {
        let guard = self
            .state
            .lock()
            .map_err(|_| FraudError::Data("memory store lock poisoned".into()))?;
        Ok(f(&guard))
    }
}

/// Snapshot of the reference state for one lookup.
pub fn ref_snapshot(s: &RefState, account_id: i64, range: BucketRange, day: i64) -> W1Snapshot {
    let mut buckets = Vec::new();
    let mut b = range.from;
    while b <= range.to {
        if let Some(r) = s.w1_bucket(account_id, b) {
            buckets.push(r.clone());
        }
        b += BUCKET_MS;
    }
    W1Snapshot {
        buckets,
        distinct_merchants_day: s
            .w1_day(account_id, day)
            .map_or(0, |d| d.distinct_merchants),
    }
}

impl FeatureStore for MemoryStore {
    async fn fetch_w1(&self, account_id: i64, range: BucketRange, day: i64) -> Result<W1Snapshot> {
        self.with(|s| ref_snapshot(s, account_id, range, day))
    }

    async fn probe_cnt(&self, account_id: i64, bucket_start: i64) -> Result<i64> {
        self.with(|s| s.w1_bucket(account_id, bucket_start).map_or(0, |r| r.cnt))
    }

    async fn export(&self) -> Result<StoreExport> {
        self.with(|s| StoreExport {
            w1_buckets: s.w1_bucket_rows(),
            w1_days: s.w1_day_rows(),
            w2_buckets: s.w2_bucket_rows(),
            w2_days: s.w2_day_rows(),
        })
    }

    async fn late_dropped(&self, workload: &str) -> Result<Option<i64>> {
        self.with(|s| {
            Some(if workload == "w2" {
                s.w2_late() as i64
            } else {
                s.w1_late() as i64
            })
        })
    }
}

/// Redis store: string keys, JSON values (contract §5).
#[derive(Clone)]
pub struct RedisStore {
    conns: Arc<Vec<MultiplexedConnection>>,
    next: Arc<AtomicUsize>,
}

impl RedisStore {
    pub async fn connect(url: &str, pool: usize) -> Result<Self> {
        let client = redis::Client::open(url)?;
        // redis-rs defaults to a 500 ms response timeout, which turns slow lookups under load into
        // errors. The benchmark records slow requests as slow; the HTTP client timeout is the only
        // limit.
        let config = redis::AsyncConnectionConfig::new().set_response_timeout(None);
        let mut conns = Vec::with_capacity(pool.max(1));
        for _ in 0..pool.max(1) {
            conns.push(
                client
                    .get_multiplexed_async_connection_with_config(&config)
                    .await?,
            );
        }
        Ok(Self {
            conns: Arc::new(conns),
            next: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn conn(&self) -> MultiplexedConnection {
        let i = self.next.fetch_add(1, Ordering::Relaxed) % self.conns.len();
        self.conns[i].clone()
    }

    async fn scan(&self, pattern: &str) -> Result<Vec<String>> {
        let mut con = self.conn();
        let mut cursor: u64 = 0;
        let mut keys = Vec::new();
        loop {
            let (next, batch): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(pattern)
                .arg("COUNT")
                .arg(10_000)
                .query_async(&mut con)
                .await?;
            keys.extend(batch);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        keys.sort();
        keys.dedup();
        Ok(keys)
    }

    async fn mget(&self, keys: &[String]) -> Result<Vec<Option<String>>> {
        let mut out = Vec::with_capacity(keys.len());
        let mut con = self.conn();
        for chunk in keys.chunks(1_000) {
            let vals: Vec<Option<String>> =
                redis::cmd("MGET").arg(chunk).query_async(&mut con).await?;
            out.extend(vals);
        }
        Ok(out)
    }

    async fn export_prefix<T>(
        &self,
        prefix: &str,
        parse: impl Fn(&Value) -> Result<T>,
        key_of: impl Fn(&T) -> (i64, i64),
    ) -> Result<Vec<T>> {
        let keys = self.scan(&format!("{prefix}:*")).await?;
        let vals = self.mget(&keys).await?;
        let mut rows = Vec::with_capacity(keys.len());
        for (k, v) in keys.iter().zip(vals) {
            // Keys may expire between SCAN and MGET.
            let Some(v) = v else { continue };
            let Some(key) = contract::parse_key(k, prefix) else {
                return Err(FraudError::Data(format!("malformed key {k:?}")));
            };
            let json: Value = serde_json::from_str(&v)
                .map_err(|e| FraudError::Data(format!("key {k}: value is not JSON: {e}")))?;
            let row = parse(&json).map_err(|e| FraudError::Data(format!("key {k}: {e}")))?;
            if key_of(&row) != key {
                return Err(FraudError::Data(format!(
                    "key {k} does not match the key fields of its value {v}"
                )));
            }
            rows.push(row);
        }
        Ok(rows)
    }
}

fn parse_json<T>(raw: Option<String>, parse: impl Fn(&Value) -> Result<T>) -> Result<Option<T>> {
    match raw {
        None => Ok(None),
        Some(s) => {
            let v: Value = serde_json::from_str(&s)?;
            parse(&v).map(Some)
        }
    }
}

impl FeatureStore for RedisStore {
    async fn fetch_w1(&self, account_id: i64, range: BucketRange, day: i64) -> Result<W1Snapshot> {
        let mut keys = Vec::with_capacity(contract::WINDOW_1H_BUCKETS as usize + 1);
        let mut b = range.from;
        while b <= range.to {
            keys.push(contract::w1_bucket_key(account_id, b));
            b += BUCKET_MS;
        }
        keys.push(contract::w1_day_key(account_id, day));
        let mut con = self.conn();
        let mut vals: Vec<Option<String>> =
            redis::cmd("MGET").arg(&keys).query_async(&mut con).await?;
        let day_raw = vals.pop().flatten();
        let mut buckets = Vec::new();
        for v in vals {
            if let Some(row) = parse_json(v, W1BucketRow::from_json)? {
                buckets.push(row);
            }
        }
        let distinct =
            parse_json(day_raw, W1DayRow::from_json)?.map_or(0, |d| d.distinct_merchants);
        Ok(W1Snapshot {
            buckets,
            distinct_merchants_day: distinct,
        })
    }

    async fn probe_cnt(&self, account_id: i64, bucket_start: i64) -> Result<i64> {
        let mut con = self.conn();
        let v: Option<String> = redis::cmd("GET")
            .arg(contract::w1_bucket_key(account_id, bucket_start))
            .query_async(&mut con)
            .await?;
        Ok(parse_json(v, W1BucketRow::from_json)?.map_or(0, |r| r.cnt))
    }

    async fn export(&self) -> Result<StoreExport> {
        let mut e = StoreExport {
            w1_buckets: self
                .export_prefix("w1", W1BucketRow::from_json, |r| {
                    (r.account_id, r.bucket_start)
                })
                .await?,
            w1_days: self
                .export_prefix("w1d", W1DayRow::from_json, |r| (r.account_id, r.day))
                .await?,
            w2_buckets: self
                .export_prefix("w2", W2BucketRow::from_json, |r| {
                    (r.account_id, r.hour_start)
                })
                .await?,
            w2_days: self
                .export_prefix("w2d", W2DayRow::from_json, |r| (r.account_id, r.day))
                .await?,
        };
        e.sort();
        Ok(e)
    }

    async fn late_dropped(&self, workload: &str) -> Result<Option<i64>> {
        let mut con = self.conn();
        let v: Option<String> = redis::cmd("GET")
            .arg(contract::late_dropped_key(workload))
            .query_async(&mut con)
            .await?;
        v.map(|s| {
            s.trim().parse::<i64>().map_err(|_| {
                FraudError::Data(format!("late-dropped counter is not an integer: {s:?}"))
            })
        })
        .transpose()
    }
}

/// Pipelined upsert of full rows (the write pattern every Redis-writing engine follows).
pub async fn redis_upsert(
    con: &mut MultiplexedConnection,
    items: &[(String, String, u64)],
) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    let mut pipe = redis::pipe();
    for (k, v, ttl) in items {
        pipe.cmd("SET").arg(k).arg(v).arg("EX").arg(*ttl).ignore();
    }
    pipe.query_async::<()>(con).await?;
    Ok(())
}

struct PgConn {
    client: tokio_postgres::Client,
    window: Statement,
    day: Statement,
    probe: Statement,
}

/// PostgreSQL-protocol store (RisingWave materialized views), prepared statements.
#[derive(Clone)]
pub struct PgStore {
    conns: Arc<Vec<PgConn>>,
    next: Arc<AtomicUsize>,
}

/// Accept `pg://`, `postgres://` and `postgresql://` URLs.
pub fn normalize_pg_url(url: &str) -> String {
    url.strip_prefix("pg://")
        .map_or_else(|| url.to_owned(), |rest| format!("postgres://{rest}"))
}

impl PgStore {
    pub async fn connect(url: &str, pool: usize) -> Result<Self> {
        let url = normalize_pg_url(url);
        let mut conns = Vec::with_capacity(pool.max(1));
        for _ in 0..pool.max(1) {
            let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    tracing::warn!(error = %e, "PostgreSQL connection closed");
                }
            });
            let window = client.prepare(contract::SQL_W1_WINDOW).await?;
            let day = client.prepare(contract::SQL_W1_DAY).await?;
            let probe = client.prepare(contract::SQL_W1_PROBE).await?;
            conns.push(PgConn {
                client,
                window,
                day,
                probe,
            });
        }
        Ok(Self {
            conns: Arc::new(conns),
            next: Arc::new(AtomicUsize::new(0)),
        })
    }

    fn conn(&self) -> &PgConn {
        let i = self.next.fetch_add(1, Ordering::Relaxed) % self.conns.len();
        &self.conns[i]
    }
}

impl FeatureStore for PgStore {
    async fn fetch_w1(&self, account_id: i64, range: BucketRange, day: i64) -> Result<W1Snapshot> {
        let c = self.conn();
        let wp: [&(dyn tokio_postgres::types::ToSql + Sync); 3] =
            [&account_id, &range.from, &range.to];
        let dp: [&(dyn tokio_postgres::types::ToSql + Sync); 2] = [&account_id, &day];
        let (rows, day_rows) =
            tokio::try_join!(c.client.query(&c.window, &wp), c.client.query(&c.day, &dp))?;
        let mut buckets = Vec::with_capacity(rows.len());
        for r in rows {
            buckets.push(W1BucketRow {
                account_id,
                bucket_start: r.try_get(0)?,
                cnt: r.try_get(1)?,
                sum_cents: r.try_get(2)?,
                max_cents: r.try_get(3)?,
                small_cnt: r.try_get(4)?,
                last_event_time: r.try_get(5)?,
                last_city_id: r.try_get(6)?,
            });
        }
        let distinct = match day_rows.first() {
            Some(r) => r.try_get(0)?,
            None => 0,
        };
        Ok(W1Snapshot {
            buckets,
            distinct_merchants_day: distinct,
        })
    }

    async fn probe_cnt(&self, account_id: i64, bucket_start: i64) -> Result<i64> {
        let c = self.conn();
        let rows = c
            .client
            .query(&c.probe, &[&account_id, &bucket_start])
            .await?;
        Ok(match rows.first() {
            Some(r) => r.try_get(0)?,
            None => 0,
        })
    }

    async fn export(&self) -> Result<StoreExport> {
        let c = self.conn();
        let w1b = c.client.query(contract::SQL_EXPORT_W1_BUCKET, &[]).await?;
        let w1d = c.client.query(contract::SQL_EXPORT_W1_DAY, &[]).await?;
        let w2b = c.client.query(contract::SQL_EXPORT_W2_BUCKET, &[]).await?;
        let w2d = c.client.query(contract::SQL_EXPORT_W2_DAY, &[]).await?;
        let mut e = StoreExport::default();
        for r in w1b {
            e.w1_buckets.push(W1BucketRow {
                account_id: r.try_get(0)?,
                bucket_start: r.try_get(1)?,
                cnt: r.try_get(2)?,
                sum_cents: r.try_get(3)?,
                max_cents: r.try_get(4)?,
                small_cnt: r.try_get(5)?,
                last_event_time: r.try_get(6)?,
                last_city_id: r.try_get(7)?,
            });
        }
        for r in w1d {
            e.w1_days.push(W1DayRow {
                account_id: r.try_get(0)?,
                day: r.try_get(1)?,
                distinct_merchants: r.try_get(2)?,
            });
        }
        for r in w2b {
            e.w2_buckets.push(W2BucketRow {
                account_id: r.try_get(0)?,
                hour_start: r.try_get(1)?,
                out_cnt: r.try_get(2)?,
                out_cents: r.try_get(3)?,
                in_cnt: r.try_get(4)?,
                in_cents: r.try_get(5)?,
            });
        }
        for r in w2d {
            e.w2_days.push(W2DayRow {
                account_id: r.try_get(0)?,
                day: r.try_get(1)?,
                distinct_senders: r.try_get(2)?,
                distinct_receivers: r.try_get(3)?,
            });
        }
        e.sort();
        Ok(e)
    }

    async fn late_dropped(&self, workload: &str) -> Result<Option<i64>> {
        let c = self.conn();
        // The relation is optional; a missing table means "not reported".
        match c
            .client
            .query(contract::SQL_LATE_DROPPED, &[&workload])
            .await
        {
            Ok(rows) => Ok(rows.first().map(|r| r.try_get(0)).transpose()?),
            Err(_) => Ok(None),
        }
    }
}

/// Runtime-selected store.
#[derive(Clone)]
pub enum AnyStore {
    Memory(MemoryStore),
    Redis(RedisStore),
    Pg(PgStore),
}

impl AnyStore {
    /// `redis://host:port`, `pg://user@host:port/db` (also `postgres://`), or `memory:`.
    pub async fn connect(url: &str, pool: usize) -> Result<Self> {
        if url.starts_with("redis://") {
            Ok(Self::Redis(RedisStore::connect(url, pool).await?))
        } else if url.starts_with("pg://")
            || url.starts_with("postgres://")
            || url.starts_with("postgresql://")
        {
            Ok(Self::Pg(PgStore::connect(url, pool).await?))
        } else if url == "memory:" {
            Ok(Self::Memory(MemoryStore::new(RefState::new(
                Default::default(),
            ))))
        } else {
            Err(FraudError::Config(format!(
                "unsupported feature store URL {url:?} (redis://… or pg://…)"
            )))
        }
    }
}

impl FeatureStore for AnyStore {
    async fn fetch_w1(&self, account_id: i64, range: BucketRange, day: i64) -> Result<W1Snapshot> {
        match self {
            Self::Memory(s) => s.fetch_w1(account_id, range, day).await,
            Self::Redis(s) => s.fetch_w1(account_id, range, day).await,
            Self::Pg(s) => s.fetch_w1(account_id, range, day).await,
        }
    }

    async fn probe_cnt(&self, account_id: i64, bucket_start: i64) -> Result<i64> {
        match self {
            Self::Memory(s) => s.probe_cnt(account_id, bucket_start).await,
            Self::Redis(s) => s.probe_cnt(account_id, bucket_start).await,
            Self::Pg(s) => s.probe_cnt(account_id, bucket_start).await,
        }
    }

    async fn export(&self) -> Result<StoreExport> {
        match self {
            Self::Memory(s) => s.export().await,
            Self::Redis(s) => s.export().await,
            Self::Pg(s) => s.export().await,
        }
    }

    async fn late_dropped(&self, workload: &str) -> Result<Option<i64>> {
        match self {
            Self::Memory(s) => s.late_dropped(workload).await,
            Self::Redis(s) => s.late_dropped(workload).await,
            Self::Pg(s) => s.late_dropped(workload).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{event::Txn, reference::AlertThresholds};

    #[tokio::test]
    async fn memory_store_serves_reference_rows() -> Result<()> {
        let mut s = RefState::new(AlertThresholds::default());
        let t0 = 1_765_238_400_000;
        for (i, dt) in [0, 5_000, 12_000, 3_600_000].iter().enumerate() {
            s.apply_txn(&Txn {
                txn_id: i as i64,
                event_time: t0 + dt,
                account_id: 1,
                merchant_id: i as i64,
                category: String::new(),
                amount_cents: 10,
                city_id: 1,
                device_id: 1,
                channel: String::new(),
            });
        }
        let store = MemoryStore::new(s);
        let range = BucketRange::for_event(t0 + 3_600_000);
        let snap = store.fetch_w1(1, range, contract::day_start(t0)).await?;
        // The bucket at t0 is 360 buckets back: outside the 1-hour range.
        assert_eq!(snap.buckets.len(), 2);
        assert_eq!(snap.distinct_merchants_day, 4);
        assert_eq!(store.probe_cnt(1, t0).await?, 2);
        assert_eq!(store.probe_cnt(2, t0).await?, 0);
        assert_eq!(store.export().await?.w1_buckets.len(), 3);
        Ok(())
    }

    #[test]
    fn pg_url_normalization() {
        assert_eq!(
            normalize_pg_url("pg://root@localhost:4566/dev"),
            "postgres://root@localhost:4566/dev"
        );
        assert_eq!(normalize_pg_url("postgres://x"), "postgres://x");
    }
}
