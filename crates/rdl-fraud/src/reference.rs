//! Reference implementation of the feature contract: a single-threaded, deterministic fold over
//! the events in Kafka offset order. It is the "answer key" for the consistency checker and is
//! also the engine of the built-in `ref` group.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    Result,
    contract::{self, LATENESS_MS, SMALL_AMOUNT_CENTS, json_i64},
    event::{Alert, AlertRule, Transfer, Txn},
};

/// `w1_bucket` row, key `(account_id, bucket_start)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct W1BucketRow {
    pub account_id: i64,
    pub bucket_start: i64,
    pub cnt: i64,
    pub sum_cents: i64,
    pub max_cents: i64,
    pub small_cnt: i64,
    pub last_event_time: i64,
    pub last_city_id: i64,
}

impl W1BucketRow {
    pub fn from_json(v: &Value) -> Result<Self> {
        Ok(Self {
            account_id: json_i64(v, "account_id")?,
            bucket_start: json_i64(v, "bucket_start")?,
            cnt: json_i64(v, "cnt")?,
            sum_cents: json_i64(v, "sum_cents")?,
            max_cents: json_i64(v, "max_cents")?,
            small_cnt: json_i64(v, "small_cnt")?,
            last_event_time: json_i64(v, "last_event_time")?,
            last_city_id: json_i64(v, "last_city_id")?,
        })
    }
}

/// `w1_day_merchants` row, key `(account_id, day)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct W1DayRow {
    pub account_id: i64,
    pub day: i64,
    pub distinct_merchants: i64,
}

impl W1DayRow {
    pub fn from_json(v: &Value) -> Result<Self> {
        Ok(Self {
            account_id: json_i64(v, "account_id")?,
            day: json_i64(v, "day")?,
            distinct_merchants: json_i64(v, "distinct_merchants")?,
        })
    }
}

/// `w2_bucket` row, key `(account_id, hour_start)`.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct W2BucketRow {
    pub account_id: i64,
    pub hour_start: i64,
    pub out_cnt: i64,
    pub out_cents: i64,
    pub in_cnt: i64,
    pub in_cents: i64,
}

impl W2BucketRow {
    pub fn from_json(v: &Value) -> Result<Self> {
        Ok(Self {
            account_id: json_i64(v, "account_id")?,
            hour_start: json_i64(v, "hour_start")?,
            out_cnt: json_i64(v, "out_cnt")?,
            out_cents: json_i64(v, "out_cents")?,
            in_cnt: json_i64(v, "in_cnt")?,
            in_cents: json_i64(v, "in_cents")?,
        })
    }
}

/// `w2_day_counterparties` row, key `(account_id, day)`.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct W2DayRow {
    pub account_id: i64,
    pub day: i64,
    pub distinct_senders: i64,
    pub distinct_receivers: i64,
}

impl W2DayRow {
    pub fn from_json(v: &Value) -> Result<Self> {
        Ok(Self {
            account_id: json_i64(v, "account_id")?,
            day: json_i64(v, "day")?,
            distinct_senders: json_i64(v, "distinct_senders")?,
            distinct_receivers: json_i64(v, "distinct_receivers")?,
        })
    }
}

/// W2 alert thresholds (profile `[w2]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertThresholds {
    pub fan_in_min_senders: i64,
    pub fan_out_min_receivers: i64,
    /// Inclusive lower bound of a structuring amount, cents.
    pub structuring_min_cents: i64,
    /// Exclusive upper bound of a structuring amount, cents.
    pub structuring_max_cents: i64,
    pub structuring_min_count: i64,
}

impl Default for AlertThresholds {
    fn default() -> Self {
        Self {
            fan_in_min_senders: 10,
            fan_out_min_receivers: 10,
            structuring_min_cents: 900_000,
            structuring_max_cents: 1_000_000,
            structuring_min_count: 3,
        }
    }
}

/// Keys touched by applying one W1 event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct W1Touch {
    pub bucket: (i64, i64),
    pub day: (i64, i64),
}

/// Keys touched and alerts fired by applying one W2 event.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct W2Touch {
    pub buckets: Vec<(i64, i64)>,
    pub days: Vec<(i64, i64)>,
    pub alerts: Vec<Alert>,
}

#[derive(Default)]
struct Watermark {
    max_seen: Option<i64>,
    late: u64,
}

impl Watermark {
    /// Returns `false` if the event is late (and counts it).
    fn admit(&mut self, event_time: i64) -> bool {
        if let Some(max) = self.max_seen
            && event_time < max - LATENESS_MS
        {
            self.late += 1;
            return false;
        }
        self.max_seen = Some(self.max_seen.map_or(event_time, |m| m.max(event_time)));
        true
    }
}

/// Reference state for both workloads.
pub struct RefState {
    thresholds: AlertThresholds,
    w1_wm: Watermark,
    /// Row plus the `txn_id` of the row that defines `last_city_id`.
    w1_buckets: HashMap<(i64, i64), (W1BucketRow, i64)>,
    w1_days: HashMap<(i64, i64), HashSet<i64>>,
    w1_applied: u64,
    w2_wm: Watermark,
    w2_buckets: HashMap<(i64, i64), W2BucketRow>,
    w2_senders: HashMap<(i64, i64), HashSet<i64>>,
    w2_receivers: HashMap<(i64, i64), HashSet<i64>>,
    w2_structuring: HashMap<(i64, i64), i64>,
    emitted: HashSet<(i64, i64, AlertRule)>,
    alerts: Vec<Alert>,
    w2_applied: u64,
}

impl RefState {
    pub fn new(thresholds: AlertThresholds) -> Self {
        Self {
            thresholds,
            w1_wm: Watermark::default(),
            w1_buckets: HashMap::new(),
            w1_days: HashMap::new(),
            w1_applied: 0,
            w2_wm: Watermark::default(),
            w2_buckets: HashMap::new(),
            w2_senders: HashMap::new(),
            w2_receivers: HashMap::new(),
            w2_structuring: HashMap::new(),
            emitted: HashSet::new(),
            alerts: Vec::new(),
            w2_applied: 0,
        }
    }

    pub fn thresholds(&self) -> AlertThresholds {
        self.thresholds
    }

    /// Apply one W1 event in offset order. Returns `None` for a late (dropped) event.
    pub fn apply_txn(&mut self, t: &Txn) -> Option<W1Touch> {
        if !self.w1_wm.admit(t.event_time) {
            return None;
        }
        self.w1_applied += 1;
        let bucket = (t.account_id, contract::bucket_start(t.event_time));
        let entry = self.w1_buckets.entry(bucket).or_insert_with(|| {
            (
                W1BucketRow {
                    account_id: t.account_id,
                    bucket_start: bucket.1,
                    cnt: 0,
                    sum_cents: 0,
                    max_cents: i64::MIN,
                    small_cnt: 0,
                    last_event_time: i64::MIN,
                    last_city_id: 0,
                },
                i64::MIN,
            )
        });
        let (row, last_txn) = entry;
        row.cnt += 1;
        row.sum_cents += t.amount_cents;
        row.max_cents = row.max_cents.max(t.amount_cents);
        if t.amount_cents <= SMALL_AMOUNT_CENTS {
            row.small_cnt += 1;
        }
        if (t.event_time, t.txn_id) > (row.last_event_time, *last_txn) {
            row.last_event_time = t.event_time;
            row.last_city_id = t.city_id;
            *last_txn = t.txn_id;
        }
        let day = (t.account_id, contract::day_start(t.event_time));
        self.w1_days.entry(day).or_default().insert(t.merchant_id);
        Some(W1Touch { bucket, day })
    }

    /// Apply one W2 event in offset order. Returns `None` for a late (dropped) event.
    pub fn apply_transfer(&mut self, t: &Transfer) -> Option<W2Touch> {
        if !self.w2_wm.admit(t.event_time) {
            return None;
        }
        self.w2_applied += 1;
        let hour = contract::hour_start(t.event_time);
        let day = contract::day_start(t.event_time);
        let mut touch = W2Touch::default();

        let out = self
            .w2_buckets
            .entry((t.from_account, hour))
            .or_insert_with(|| W2BucketRow {
                account_id: t.from_account,
                hour_start: hour,
                ..W2BucketRow::default()
            });
        out.out_cnt += 1;
        out.out_cents += t.amount_cents;
        let inb = self
            .w2_buckets
            .entry((t.to_account, hour))
            .or_insert_with(|| W2BucketRow {
                account_id: t.to_account,
                hour_start: hour,
                ..W2BucketRow::default()
            });
        inb.in_cnt += 1;
        inb.in_cents += t.amount_cents;
        touch.buckets.push((t.from_account, hour));
        if t.to_account != t.from_account {
            touch.buckets.push((t.to_account, hour));
        }

        // Make sure both accounts have a counterparty row even if one side stays empty.
        self.w2_senders.entry((t.from_account, day)).or_default();
        self.w2_receivers.entry((t.to_account, day)).or_default();
        let receivers = self.w2_receivers.entry((t.from_account, day)).or_default();
        let new_receiver = receivers.insert(t.to_account);
        let receivers_len = receivers.len() as i64;
        let senders = self.w2_senders.entry((t.to_account, day)).or_default();
        let new_sender = senders.insert(t.from_account);
        let senders_len = senders.len() as i64;
        touch.days.push((t.from_account, day));
        if t.to_account != t.from_account {
            touch.days.push((t.to_account, day));
        }

        let th = self.thresholds;
        if t.amount_cents >= th.structuring_min_cents && t.amount_cents < th.structuring_max_cents {
            let n = self
                .w2_structuring
                .entry((t.from_account, day))
                .or_insert(0);
            *n += 1;
            if *n >= th.structuring_min_count {
                self.fire(t.from_account, day, AlertRule::Structuring, t, &mut touch);
            }
        }
        if new_receiver && receivers_len >= th.fan_out_min_receivers {
            self.fire(t.from_account, day, AlertRule::FanOut, t, &mut touch);
        }
        if new_sender && senders_len >= th.fan_in_min_senders {
            self.fire(t.to_account, day, AlertRule::FanIn, t, &mut touch);
        }
        Some(touch)
    }

    fn fire(
        &mut self,
        account_id: i64,
        day: i64,
        rule: AlertRule,
        t: &Transfer,
        touch: &mut W2Touch,
    ) {
        if self.emitted.insert((account_id, day, rule)) {
            let alert = Alert {
                account_id,
                day,
                rule,
                trigger_event_time: t.event_time,
                trigger_transfer_id: t.transfer_id,
            };
            self.alerts.push(alert.clone());
            touch.alerts.push(alert);
        }
    }

    pub fn w1_late(&self) -> u64 {
        self.w1_wm.late
    }

    pub fn w2_late(&self) -> u64 {
        self.w2_wm.late
    }

    pub fn w1_applied(&self) -> u64 {
        self.w1_applied
    }

    pub fn w2_applied(&self) -> u64 {
        self.w2_applied
    }

    pub fn w1_max_event_time(&self) -> Option<i64> {
        self.w1_wm.max_seen
    }

    pub fn w1_bucket(&self, account_id: i64, bucket_start: i64) -> Option<&W1BucketRow> {
        self.w1_buckets
            .get(&(account_id, bucket_start))
            .map(|(row, _)| row)
    }

    pub fn w1_day(&self, account_id: i64, day: i64) -> Option<W1DayRow> {
        self.w1_days.get(&(account_id, day)).map(|set| W1DayRow {
            account_id,
            day,
            distinct_merchants: set.len() as i64,
        })
    }

    pub fn w2_bucket(&self, account_id: i64, hour_start: i64) -> Option<&W2BucketRow> {
        self.w2_buckets.get(&(account_id, hour_start))
    }

    pub fn w2_day(&self, account_id: i64, day: i64) -> Option<W2DayRow> {
        let senders = self.w2_senders.get(&(account_id, day));
        let receivers = self.w2_receivers.get(&(account_id, day));
        if senders.is_none() && receivers.is_none() {
            return None;
        }
        Some(W2DayRow {
            account_id,
            day,
            distinct_senders: senders.map_or(0, |s| s.len() as i64),
            distinct_receivers: receivers.map_or(0, |s| s.len() as i64),
        })
    }

    /// All W1 bucket rows, sorted by key.
    pub fn w1_bucket_rows(&self) -> Vec<W1BucketRow> {
        let mut rows: Vec<_> = self.w1_buckets.values().map(|(r, _)| r.clone()).collect();
        rows.sort();
        rows
    }

    pub fn w1_day_rows(&self) -> Vec<W1DayRow> {
        let mut rows: Vec<_> = self
            .w1_days
            .iter()
            .map(|(&(account_id, day), set)| W1DayRow {
                account_id,
                day,
                distinct_merchants: set.len() as i64,
            })
            .collect();
        rows.sort();
        rows
    }

    pub fn w2_bucket_rows(&self) -> Vec<W2BucketRow> {
        let mut rows: Vec<_> = self.w2_buckets.values().cloned().collect();
        rows.sort();
        rows
    }

    pub fn w2_day_rows(&self) -> Vec<W2DayRow> {
        let keys: HashSet<(i64, i64)> = self
            .w2_senders
            .keys()
            .chain(self.w2_receivers.keys())
            .copied()
            .collect();
        let mut rows: Vec<_> = keys
            .into_iter()
            .filter_map(|(a, d)| self.w2_day(a, d))
            .collect();
        rows.sort();
        rows
    }

    /// Alerts in the order they fired.
    pub fn alerts(&self) -> &[Alert] {
        &self.alerts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_765_238_400_000; // 2025-12-09T00:00:00Z, a day and bucket boundary

    fn txn(id: i64, t: i64, account: i64, merchant: i64, amount: i64, city: i64) -> Txn {
        Txn {
            txn_id: id,
            event_time: t,
            account_id: account,
            merchant_id: merchant,
            category: "grocery_pos".into(),
            amount_cents: amount,
            city_id: city,
            device_id: 1,
            channel: "pos".into(),
        }
    }

    fn xfer(id: i64, t: i64, from: i64, to: i64, amount: i64) -> Transfer {
        Transfer {
            transfer_id: id,
            event_time: t,
            from_account: from,
            to_account: to,
            from_bank: 1,
            to_bank: 2,
            amount_cents: amount,
            currency: "US Dollar".into(),
            payment_format: "ACH".into(),
        }
    }

    #[test]
    fn w1_bucket_aggregates_and_last_city_tie_break() {
        let mut s = RefState::new(AlertThresholds::default());
        s.apply_txn(&txn(1, T0 + 100, 7, 1, 100, 10));
        s.apply_txn(&txn(5, T0 + 900, 7, 2, 5_000, 11));
        // Same millisecond as txn 5 but smaller txn_id: must not win last_city_id.
        s.apply_txn(&txn(3, T0 + 900, 7, 2, 50, 12));
        // Earlier event arriving later (within lateness): counted, not "last".
        s.apply_txn(&txn(9, T0 + 50, 7, 3, 70, 13));
        // Next bucket.
        s.apply_txn(&txn(10, T0 + 10_000, 7, 1, 1, 14));

        let rows = s.w1_bucket_rows();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0],
            W1BucketRow {
                account_id: 7,
                bucket_start: T0,
                cnt: 4,
                sum_cents: 5_220,
                max_cents: 5_000,
                small_cnt: 3,
                last_event_time: T0 + 900,
                last_city_id: 11,
            }
        );
        assert_eq!(rows[1].bucket_start, T0 + 10_000);
        assert_eq!(rows[1].cnt, 1);
        assert_eq!(
            s.w1_day_rows(),
            vec![W1DayRow {
                account_id: 7,
                day: T0,
                distinct_merchants: 3
            }]
        );
    }

    #[test]
    fn last_city_tie_break_is_order_independent() {
        let a = txn(3, T0 + 900, 7, 2, 50, 12);
        let b = txn(5, T0 + 900, 7, 2, 50, 11);
        let mut s1 = RefState::new(AlertThresholds::default());
        s1.apply_txn(&a);
        s1.apply_txn(&b);
        let mut s2 = RefState::new(AlertThresholds::default());
        s2.apply_txn(&b);
        s2.apply_txn(&a);
        assert_eq!(s1.w1_bucket_rows(), s2.w1_bucket_rows());
        assert_eq!(s1.w1_bucket_rows()[0].last_city_id, 11);
    }

    #[test]
    fn disorder_within_two_seconds_is_kept_beyond_is_dropped() {
        let mut s = RefState::new(AlertThresholds::default());
        assert!(s.apply_txn(&txn(1, T0 + 5_000, 1, 1, 10, 1)).is_some());
        // Exactly 2000 ms behind the max: kept.
        assert!(s.apply_txn(&txn(2, T0 + 3_000, 1, 1, 10, 1)).is_some());
        // 2001 ms behind: dropped and counted.
        assert!(s.apply_txn(&txn(3, T0 + 2_999, 1, 1, 10, 1)).is_none());
        assert_eq!(s.w1_late(), 1);
        assert_eq!(s.w1_applied(), 2);
        assert_eq!(s.w1_bucket_rows()[0].cnt, 2);
    }

    #[test]
    fn w2_buckets_and_counterparties() {
        let mut s = RefState::new(AlertThresholds::default());
        s.apply_transfer(&xfer(1, T0 + 1, 1, 2, 100));
        s.apply_transfer(&xfer(2, T0 + 2, 1, 3, 200));
        s.apply_transfer(&xfer(3, T0 + 3, 2, 2, 50)); // self transfer
        let b = s.w2_bucket_rows();
        let one = b.iter().find(|r| r.account_id == 1).cloned();
        assert_eq!(
            one,
            Some(W2BucketRow {
                account_id: 1,
                hour_start: T0,
                out_cnt: 2,
                out_cents: 300,
                in_cnt: 0,
                in_cents: 0
            })
        );
        let two = b.iter().find(|r| r.account_id == 2).cloned();
        assert_eq!(
            two,
            Some(W2BucketRow {
                account_id: 2,
                hour_start: T0,
                out_cnt: 1,
                out_cents: 50,
                in_cnt: 2,
                in_cents: 150
            })
        );
        let d = s.w2_day_rows();
        assert_eq!(d.len(), 3);
        assert_eq!(
            d[0],
            W2DayRow {
                account_id: 1,
                day: T0,
                distinct_senders: 0,
                distinct_receivers: 2
            }
        );
        assert_eq!(
            d[1],
            W2DayRow {
                account_id: 2,
                day: T0,
                distinct_senders: 2,
                distinct_receivers: 1
            }
        );
    }

    #[test]
    fn fan_in_fires_once_at_first_satisfying_event() {
        let mut s = RefState::new(AlertThresholds::default());
        let mut fired = Vec::new();
        for i in 0..15 {
            // sender 100 repeats once: duplicates do not count as distinct.
            let from = if i == 3 { 100 } else { 100 + i };
            let touch = s.apply_transfer(&xfer(i + 1, T0 + i * 1_000, from, 9, 10));
            if let Some(t) = touch {
                fired.extend(t.alerts);
            }
        }
        assert_eq!(fired.len(), 1);
        // Senders: 100,101,102,(100),104,...: the 10th distinct sender arrives with i=10.
        assert_eq!(
            fired[0],
            Alert {
                account_id: 9,
                day: T0,
                rule: AlertRule::FanIn,
                trigger_event_time: T0 + 10_000,
                trigger_transfer_id: 11,
            }
        );
        assert_eq!(s.alerts().len(), 1);
    }

    #[test]
    fn fan_out_and_structuring_fire_once_per_day() {
        let mut s = RefState::new(AlertThresholds::default());
        for i in 0..12 {
            s.apply_transfer(&xfer(i + 1, T0 + i, 5, 1000 + i, 950_000));
        }
        // Next day: counters restart.
        for i in 0..3 {
            s.apply_transfer(&xfer(100 + i, T0 + contract::DAY_MS + i, 5, 1, 999_999));
        }
        // Amount at the exclusive upper bound does not count.
        s.apply_transfer(&xfer(200, T0 + 2 * contract::DAY_MS, 5, 1, 1_000_000));
        let alerts = s.alerts().to_vec();
        let structuring: Vec<_> = alerts
            .iter()
            .filter(|a| a.rule == AlertRule::Structuring)
            .collect();
        assert_eq!(structuring.len(), 2);
        assert_eq!(structuring[0].trigger_transfer_id, 3);
        assert_eq!(structuring[1].trigger_transfer_id, 102);
        let fan_out: Vec<_> = alerts
            .iter()
            .filter(|a| a.rule == AlertRule::FanOut)
            .collect();
        assert_eq!(fan_out.len(), 1);
        assert_eq!(fan_out[0].trigger_transfer_id, 10);
        assert_eq!(fan_out[0].trigger_event_time, T0 + 9);
    }

    #[test]
    fn late_transfers_do_not_count_toward_alerts() {
        let th = AlertThresholds {
            structuring_min_count: 2,
            ..AlertThresholds::default()
        };
        let mut s = RefState::new(th);
        s.apply_transfer(&xfer(1, T0 + 10_000, 5, 1, 950_000));
        assert!(
            s.apply_transfer(&xfer(2, T0 + 1_000, 5, 1, 950_000))
                .is_none()
        );
        assert!(s.alerts().is_empty());
        assert_eq!(s.w2_late(), 1);
    }
}
