//! Window merge (done by the decision service, never by an engine) and the model feature vector.

use chrono::{DateTime, Timelike};
use serde::{Deserialize, Serialize};

use crate::{
    contract::{self, BUCKET_MS, WINDOW_1H_BUCKETS, WINDOW_1M_BUCKETS, WINDOW_10M_BUCKETS},
    event::Txn,
    history::AccountProfile,
    reference::W1BucketRow,
};

/// The bucket rows and day row an online lookup returns for one transaction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct W1Snapshot {
    /// Rows with `bucket_start` in `[from, to]`, any order.
    pub buckets: Vec<W1BucketRow>,
    /// `w1_day_merchants.distinct_merchants` for the transaction's day (0 when absent).
    pub distinct_merchants_day: i64,
}

/// Bucket range used for one decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketRange {
    pub from: i64,
    pub to: i64,
}

impl BucketRange {
    /// The 1-hour lookup range for a transaction: 360 buckets ending with the event's bucket.
    pub fn for_event(event_time: i64) -> Self {
        let to = contract::bucket_start(event_time);
        Self {
            from: to - (WINDOW_1H_BUCKETS - 1) * BUCKET_MS,
            to,
        }
    }
}

/// Merged window features (sums over the 6 / 60 / 360 most recent buckets).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowFeatures {
    pub cnt_1m: i64,
    pub sum_1m: i64,
    pub max_1m: i64,
    pub cnt_10m: i64,
    pub sum_10m: i64,
    pub small_10m: i64,
    pub cnt_1h: i64,
    pub sum_1h: i64,
    pub max_1h: i64,
    pub distinct_merchants_day: i64,
    /// `last_event_time` of the latest bucket in the 1-hour range (None when empty).
    pub last_event_time: Option<i64>,
    pub last_city_id: Option<i64>,
}

/// Merge bucket rows into window features. Rows outside `range` are ignored, so a store that
/// returns extra rows cannot change the result.
pub fn merge_windows(range: BucketRange, snapshot: &W1Snapshot) -> WindowFeatures {
    let b = range.to;
    let lo_1m = b - (WINDOW_1M_BUCKETS - 1) * BUCKET_MS;
    let lo_10m = b - (WINDOW_10M_BUCKETS - 1) * BUCKET_MS;
    let mut f = WindowFeatures {
        distinct_merchants_day: snapshot.distinct_merchants_day,
        ..WindowFeatures::default()
    };
    let mut max_1m = None::<i64>;
    let mut max_1h = None::<i64>;
    let mut last: Option<(i64, i64)> = None;
    for row in &snapshot.buckets {
        if row.bucket_start < range.from || row.bucket_start > range.to {
            continue;
        }
        f.cnt_1h += row.cnt;
        f.sum_1h += row.sum_cents;
        max_1h = Some(max_1h.map_or(row.max_cents, |m| m.max(row.max_cents)));
        if row.bucket_start >= lo_10m {
            f.cnt_10m += row.cnt;
            f.sum_10m += row.sum_cents;
            f.small_10m += row.small_cnt;
        }
        if row.bucket_start >= lo_1m {
            f.cnt_1m += row.cnt;
            f.sum_1m += row.sum_cents;
            max_1m = Some(max_1m.map_or(row.max_cents, |m| m.max(row.max_cents)));
        }
        // Buckets cover disjoint time ranges, so `last_event_time` is unique across rows.
        if last.is_none_or(|(t, _)| row.last_event_time > t) {
            last = Some((row.last_event_time, row.last_city_id));
        }
    }
    f.max_1m = max_1m.unwrap_or(0);
    f.max_1h = max_1h.unwrap_or(0);
    f.last_event_time = last.map(|(t, _)| t);
    f.last_city_id = last.map(|(_, c)| c);
    f
}

/// Fixed category list (Sparkov categories); index is the `category_code` model feature.
pub const CATEGORIES: [&str; 14] = [
    "entertainment",
    "food_dining",
    "gas_transport",
    "grocery_net",
    "grocery_pos",
    "health_fitness",
    "home",
    "kids_pets",
    "misc_net",
    "misc_pos",
    "personal_care",
    "shopping_net",
    "shopping_pos",
    "travel",
];

pub fn category_code(category: &str) -> i64 {
    CATEGORIES
        .iter()
        .position(|c| *c == category)
        .map_or(-1, |i| i as i64)
}

pub fn channel_code(channel: &str) -> i64 {
    match channel {
        "pos" => 0,
        "online" => 1,
        _ => 2,
    }
}

/// Model feature names, in model input order.
pub const MODEL_FEATURES: [&str; 20] = [
    "amount_cents",
    "cnt_1m",
    "sum_1m",
    "max_1m",
    "cnt_10m",
    "sum_10m",
    "small_10m",
    "cnt_1h",
    "sum_1h",
    "max_1h",
    "distinct_merchants_day",
    "secs_since_last",
    "city_changed",
    "avg_amount_30d",
    "amount_ratio",
    "new_device",
    "new_city",
    "hour_of_day",
    "category_code",
    "channel_code",
];

/// Build the model input vector. Values are computed in f64 and rounded once to f32, which is
/// what XGBoost does with its input matrix.
pub fn model_vector(txn: &Txn, w: &WindowFeatures, profile: Option<&AccountProfile>) -> [f32; 20] {
    let secs_since_last = w
        .last_event_time
        .map_or(-1.0, |t| (txn.event_time - t) as f64 / 1000.0);
    let city_changed = match w.last_city_id {
        Some(c) if c != txn.city_id => 1.0,
        _ => 0.0,
    };
    let (avg, ratio, new_device, new_city) = match profile {
        Some(p) => {
            let avg = p.avg_amount_cents as f64;
            let ratio = if p.avg_amount_cents > 0 {
                txn.amount_cents as f64 / avg
            } else {
                0.0
            };
            let new_device = if p.devices.contains(&txn.device_id) {
                0.0
            } else {
                1.0
            };
            let new_city = if p.cities.contains(&txn.city_id) {
                0.0
            } else {
                1.0
            };
            (avg, ratio, new_device, new_city)
        }
        None => (0.0, 0.0, 0.0, 0.0),
    };
    let hour = DateTime::from_timestamp_millis(txn.event_time).map_or(0, |d| d.hour()) as f64;
    let v: [f64; 20] = [
        txn.amount_cents as f64,
        w.cnt_1m as f64,
        w.sum_1m as f64,
        w.max_1m as f64,
        w.cnt_10m as f64,
        w.sum_10m as f64,
        w.small_10m as f64,
        w.cnt_1h as f64,
        w.sum_1h as f64,
        w.max_1h as f64,
        w.distinct_merchants_day as f64,
        secs_since_last,
        city_changed,
        avg,
        ratio,
        new_device,
        new_city,
        hour,
        category_code(&txn.category) as f64,
        channel_code(&txn.channel) as f64,
    ];
    v.map(|x| x as f32)
}

#[cfg(test)]
mod tests {
    use super::*;

    const B: i64 = 1_765_238_400_000;

    fn row(bucket_start: i64, cnt: i64, max: i64, small: i64, last: i64, city: i64) -> W1BucketRow {
        W1BucketRow {
            account_id: 1,
            bucket_start,
            cnt,
            sum_cents: cnt * 10,
            max_cents: max,
            small_cnt: small,
            last_event_time: last,
            last_city_id: city,
        }
    }

    #[test]
    fn windows_sum_the_right_buckets() {
        let range = BucketRange::for_event(B + 1234);
        assert_eq!(range.to, B);
        assert_eq!(range.from, B - 359 * BUCKET_MS);
        let snap = W1Snapshot {
            buckets: vec![
                row(B, 2, 500, 1, B + 900, 3),                            // 1m
                row(B - 5 * BUCKET_MS, 1, 900, 0, B - 49_000, 4),         // 1m (oldest)
                row(B - 6 * BUCKET_MS, 4, 9_000, 2, B - 59_000, 5),       // 10m only
                row(B - 59 * BUCKET_MS, 1, 1, 1, B - 589_000, 6),         // 10m (oldest)
                row(B - 60 * BUCKET_MS, 3, 20_000, 3, B - 599_000, 7),    // 1h only
                row(B - 359 * BUCKET_MS, 1, 1, 1, B - 3_589_000, 8),      // 1h (oldest)
                row(B - 360 * BUCKET_MS, 9, 99_999, 9, B - 3_599_000, 9), // outside
                row(B + BUCKET_MS, 9, 99_999, 9, B + 10_500, 9),          // outside (future)
            ],
            distinct_merchants_day: 4,
        };
        let f = merge_windows(range, &snap);
        assert_eq!(f.cnt_1m, 3);
        assert_eq!(f.max_1m, 900);
        assert_eq!(f.sum_1m, 30);
        assert_eq!(f.cnt_10m, 8);
        assert_eq!(f.small_10m, 4);
        assert_eq!(f.cnt_1h, 12);
        assert_eq!(f.max_1h, 20_000);
        assert_eq!(f.last_event_time, Some(B + 900));
        assert_eq!(f.last_city_id, Some(3));
        assert_eq!(f.distinct_merchants_day, 4);
    }

    #[test]
    fn empty_snapshot_gives_zero_features() {
        let f = merge_windows(BucketRange::for_event(B), &W1Snapshot::default());
        assert_eq!(f, WindowFeatures::default());
    }
}
