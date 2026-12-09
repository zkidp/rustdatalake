//! Constants and key/SQL formats of the feature contract (`bench/fraud/CONTRACT.md`).

use serde_json::Value;

use crate::{FraudError, Result};

/// W1 bucket width.
pub const BUCKET_MS: i64 = 10_000;
/// W2 bucket width.
pub const HOUR_MS: i64 = 3_600_000;
/// Day width (UTC).
pub const DAY_MS: i64 = 86_400_000;
/// Allowed out-of-orderness: an event is late iff `event_time < max_seen - LATENESS_MS`.
pub const LATENESS_MS: i64 = 2_000;

/// Number of 10-second buckets in each W1 window.
pub const WINDOW_1M_BUCKETS: i64 = 6;
pub const WINDOW_10M_BUCKETS: i64 = 60;
pub const WINDOW_1H_BUCKETS: i64 = 360;

/// Small-amount threshold for `small_cnt` (inclusive), cents.
pub const SMALL_AMOUNT_CENTS: i64 = 100;

/// Redis TTLs (seconds) for engines that can set them.
pub const TTL_W1_BUCKET_SECS: u64 = 4_200;
pub const TTL_W1_DAY_SECS: u64 = 172_800;
pub const TTL_W2_BUCKET_SECS: u64 = 90_000;
pub const TTL_W2_DAY_SECS: u64 = 172_800;

/// Minimum retention every engine must guarantee (the checker compares only these rows).
pub const RETAIN_W1_BUCKET_MS: i64 = 3_600_000;

pub const TOPIC_TXN: &str = "txn";
pub const TOPIC_DECISIONS: &str = "decisions";
pub const TOPIC_TRANSFER: &str = "transfer";
pub const TOPIC_ALERTS: &str = "alerts";
pub const ALL_TOPICS: [&str; 4] = [TOPIC_TXN, TOPIC_DECISIONS, TOPIC_TRANSFER, TOPIC_ALERTS];

/// Redis key holding the engine-reported late-event count per workload (optional).
pub fn late_dropped_key(workload: &str) -> String {
    format!("rdl:late_dropped:{workload}")
}

pub const fn bucket_start(event_time: i64) -> i64 {
    event_time - event_time.rem_euclid(BUCKET_MS)
}

pub const fn hour_start(event_time: i64) -> i64 {
    event_time - event_time.rem_euclid(HOUR_MS)
}

pub const fn day_start(event_time: i64) -> i64 {
    event_time - event_time.rem_euclid(DAY_MS)
}

pub fn w1_bucket_key(account_id: i64, bucket_start: i64) -> String {
    format!("w1:{account_id}:{bucket_start}")
}

pub fn w1_day_key(account_id: i64, day: i64) -> String {
    format!("w1d:{account_id}:{day}")
}

pub fn w2_bucket_key(account_id: i64, hour_start: i64) -> String {
    format!("w2:{account_id}:{hour_start}")
}

pub fn w2_day_key(account_id: i64, day: i64) -> String {
    format!("w2d:{account_id}:{day}")
}

/// Parse a `prefix:{a}:{b}` Redis key.
pub fn parse_key(key: &str, prefix: &str) -> Option<(i64, i64)> {
    let rest = key.strip_prefix(prefix)?.strip_prefix(':')?;
    let (a, b) = rest.split_once(':')?;
    Some((a.parse().ok()?, b.parse().ok()?))
}

/// Read a 64-bit integer field from a JSON object. Accepts a JSON integer or a decimal string.
pub fn json_i64(value: &Value, field: &str) -> Result<i64> {
    match value.get(field) {
        Some(Value::Number(n)) => n.as_i64().ok_or_else(|| {
            FraudError::Data(format!("field `{field}` is not a 64-bit integer: {n}"))
        }),
        Some(Value::String(s)) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| FraudError::Data(format!("field `{field}` is not an integer: {s:?}"))),
        Some(other) => Err(FraudError::Data(format!(
            "field `{field}` has unexpected JSON type: {other}"
        ))),
        None => Err(FraudError::Data(format!("missing field `{field}`"))),
    }
}

/// Prepared statements used by the decision service against a PostgreSQL-protocol store (R/direct).
pub const SQL_W1_WINDOW: &str = "SELECT bucket_start, cnt, sum_cents, max_cents, small_cnt, last_event_time, last_city_id FROM w1_bucket WHERE account_id = $1 AND bucket_start >= $2 AND bucket_start <= $3";
pub const SQL_W1_DAY: &str =
    "SELECT distinct_merchants FROM w1_day_merchants WHERE account_id = $1 AND day = $2";
pub const SQL_W1_PROBE: &str =
    "SELECT cnt FROM w1_bucket WHERE account_id = $1 AND bucket_start = $2";
/// Full exports used by the checker.
pub const SQL_EXPORT_W1_BUCKET: &str = "SELECT account_id, bucket_start, cnt, sum_cents, max_cents, small_cnt, last_event_time, last_city_id FROM w1_bucket";
pub const SQL_EXPORT_W1_DAY: &str =
    "SELECT account_id, day, distinct_merchants FROM w1_day_merchants";
pub const SQL_EXPORT_W2_BUCKET: &str =
    "SELECT account_id, hour_start, out_cnt, out_cents, in_cnt, in_cents FROM w2_bucket";
pub const SQL_EXPORT_W2_DAY: &str =
    "SELECT account_id, day, distinct_senders, distinct_receivers FROM w2_day_counterparties";
/// Optional engine-reported late counts (`late_dropped(workload VARCHAR, n BIGINT)`).
pub const SQL_LATE_DROPPED: &str = "SELECT n FROM late_dropped WHERE workload = $1";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_boundaries() {
        assert_eq!(bucket_start(1_765_000_009_999), 1_765_000_000_000);
        assert_eq!(bucket_start(1_765_000_010_000), 1_765_000_010_000);
        assert_eq!(hour_start(3_600_000 * 5 + 1), 3_600_000 * 5);
        assert_eq!(day_start(DAY_MS * 3 + DAY_MS - 1), DAY_MS * 3);
    }

    #[test]
    fn keys_round_trip() {
        let key = w1_bucket_key(42, 1_765_000_000_000);
        assert_eq!(key, "w1:42:1765000000000");
        assert_eq!(parse_key(&key, "w1"), Some((42, 1_765_000_000_000)));
        assert_eq!(parse_key("w1d:1:2", "w1"), None);
        assert_eq!(parse_key("w1d:1:2", "w1d"), Some((1, 2)));
    }

    #[test]
    fn json_integers_accept_numbers_and_strings() -> Result<()> {
        let v: Value = serde_json::from_str(r#"{"a": 4992346398065154184, "b": "17", "c": 1.5}"#)?;
        assert_eq!(json_i64(&v, "a")?, 4_992_346_398_065_154_184);
        assert_eq!(json_i64(&v, "b")?, 17);
        assert!(json_i64(&v, "c").is_err());
        assert!(json_i64(&v, "d").is_err());
        Ok(())
    }
}
