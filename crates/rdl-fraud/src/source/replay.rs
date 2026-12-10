//! Proportional time compression for dataset replays.
//!
//! Rows are stably sorted by original time. Rows that share a timestamp (IBM AML has minute
//! resolution) are first spread evenly over the gap to the next distinct timestamp: the `k`-th
//! of `c` rows at time `t` gets the effective time `t + k / c * (t_next - t)`; the last group
//! keeps `t`. A run of `d` seconds at `r` events/s needs `N = ceil(r * d)` rows; with `e_i` the
//! effective time of the row of sorted rank `i`, row `i` is scheduled at
//! `(e_i - e_0) * d / (e_N - e_0)` after the run start, so the replayed window averages the
//! target rate while keeping the dataset's relative timing. A dataset with fewer than `N` rows is
//! replayed whole, scaled so it averages `r`. Relative order (including ties) is preserved. IDs
//! are re-assigned as the 1-based replay sequence number; the original identifier is kept in
//! the label.

use crate::{
    FraudError, Result,
    event::{Label, Scheduled, Transfer, Txn},
};

pub struct ReplayRow<E> {
    /// Original event time, epoch ms.
    pub orig_ms: i64,
    pub event: E,
    pub label: Label,
}

/// Events whose id and event time are rewritten by a replay.
pub trait Retime {
    fn set_id(&mut self, id: i64);
    fn set_time(&mut self, t: i64);
}

impl Retime for Txn {
    fn set_id(&mut self, id: i64) {
        self.txn_id = id;
    }
    fn set_time(&mut self, t: i64) {
        self.event_time = t;
    }
}

impl Retime for Transfer {
    fn set_id(&mut self, id: i64) {
        self.transfer_id = id;
    }
    fn set_time(&mut self, t: i64) {
        self.event_time = t;
    }
}

/// Mapping from sorted rank to offset after the run start (µs).
#[derive(Clone, Debug, PartialEq)]
pub struct Compression {
    /// Effective times (ms) of ranks `0..=last needed rank`.
    eff: Vec<f64>,
    pub t_end: i64,
    pub window_us: u64,
    /// All needed rows share one timestamp: schedule by rank at the target rate instead.
    pub by_rank: bool,
    pub rate: f64,
}

impl Compression {
    /// Plan from the **sorted** original times of the whole dataset.
    pub fn plan(sorted: &[i64], rate: f64, duration_us: u64) -> Result<Self> {
        if sorted.is_empty() {
            return Err(FraudError::Data("dataset is empty".into()));
        }
        if rate <= 0.0 {
            return Err(FraudError::Config("rate must be positive".into()));
        }
        let needed = (rate * duration_us as f64 / 1e6).ceil().max(1.0) as usize;
        let last = needed.min(sorted.len() - 1);
        let mut eff = Vec::with_capacity(last + 1);
        let mut i = 0;
        while i <= last {
            let t = sorted[i];
            let mut j = i;
            while j < sorted.len() && sorted[j] == t {
                j += 1;
            }
            let count = (j - i) as f64;
            let gap = sorted.get(j).map_or(0.0, |next| (next - t) as f64);
            for k in i..j.min(last + 1) {
                eff.push(t as f64 + (k - i) as f64 / count * gap);
            }
            i = j;
        }
        let window_us = if needed < sorted.len() {
            duration_us
        } else {
            (sorted.len() as f64 / rate * 1e6).round() as u64
        };
        let by_rank = eff[last] <= eff[0];
        Ok(Self {
            eff,
            t_end: sorted[last],
            window_us,
            by_rank,
            rate,
        })
    }

    /// Offset of the row of 0-based sorted rank `rank` (`u64::MAX` beyond the planned rows).
    pub fn offset_us(&self, rank: usize) -> u64 {
        if self.by_rank {
            return (rank as f64 * 1e6 / self.rate) as u64;
        }
        let Some(e) = self.eff.get(rank) else {
            return u64::MAX;
        };
        let (e0, e_end) = (self.eff[0], self.eff[self.eff.len() - 1]);
        ((e - e0) / (e_end - e0) * self.window_us as f64)
            .round()
            .max(0.0) as u64
    }
}

/// Compress a full dataset (all rows in memory). Event times are set to the offset in ms
/// (relative); the loader adds the run start.
pub fn compress<E: Retime>(
    mut rows: Vec<ReplayRow<E>>,
    rate: f64,
    duration_us: u64,
) -> Result<Vec<Scheduled<E>>> {
    rows.sort_by_key(|r| r.orig_ms);
    let times: Vec<i64> = rows.iter().map(|r| r.orig_ms).collect();
    let plan = Compression::plan(&times, rate, duration_us)?;
    let mut out = Vec::new();
    for (i, mut r) in rows.into_iter().enumerate() {
        let off = plan.offset_us(i);
        if off >= duration_us {
            break;
        }
        let id = i as i64 + 1;
        r.event.set_id(id);
        r.event.set_time((off / 1000) as i64);
        r.label.id = id;
        out.push(Scheduled {
            offset_us: off,
            event: r.event,
            label: r.label,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(t: i64, tag: &str) -> ReplayRow<Txn> {
        ReplayRow {
            orig_ms: t,
            event: Txn {
                txn_id: 0,
                event_time: t,
                account_id: 1,
                merchant_id: 1,
                category: String::new(),
                amount_cents: 1,
                city_id: 1,
                device_id: 1,
                channel: String::new(),
            },
            label: Label {
                original_id: tag.into(),
                ..Label::normal(0)
            },
        }
    }

    #[test]
    fn compresses_proportionally_and_keeps_order() -> Result<()> {
        // 5 rows over 400 s of dataset time; at 1000/s they take 5 ms (speed-up 80 000).
        let rows = vec![
            row(400_000, "e"),
            row(0, "a"),
            row(100_000, "b"),
            row(100_000, "c"),
            row(200_000, "d"),
        ];
        let out = compress(rows, 1000.0, u64::MAX)?;
        let tags: Vec<_> = out.iter().map(|s| s.label.original_id.clone()).collect();
        assert_eq!(tags, ["a", "b", "c", "d", "e"]);
        let offs: Vec<_> = out.iter().map(|s| s.offset_us).collect();
        // The two rows at 100 s are spread over the gap to 200 s.
        assert_eq!(offs, [0, 1_250, 1_875, 2_500, 5_000]);
        assert_eq!(out[3].event.event_time, 2);
        let ids: Vec<_> = out.iter().map(|s| s.event.txn_id).collect();
        assert_eq!(ids, [1, 2, 3, 4, 5]);
        // A 1000 µs run at 1000/s needs one row: the window ends at the second row's time.
        let short = compress(
            vec![row(0, "a"), row(100_000, "b"), row(400_000, "c")],
            1000.0,
            1_000,
        )?;
        assert_eq!(short.len(), 1);
        Ok(())
    }
}

#[cfg(test)]
mod window_tests {
    use super::*;

    /// Dense start, sparse tail: the run still averages the target rate.
    #[test]
    fn replayed_window_averages_the_target_rate() -> Result<()> {
        // 900 rows in the first 10 s of dataset time, then 100 rows over the next 990 s.
        let mut times: Vec<i64> = (0..900).map(|i| i * 10).collect();
        times.extend((0..100).map(|i| 10_000 + i * 9_900));
        let plan = Compression::plan(&times, 100.0, 5_000_000)?; // 5 s at 100/s → 500 rows
        let kept = times
            .iter()
            .enumerate()
            .filter(|(i, _)| plan.offset_us(*i) < 5_000_000)
            .count();
        assert_eq!(kept, 500);
        // Proportional: equal dataset gaps stay equal.
        let d1 = plan.offset_us(1) - plan.offset_us(0);
        let d2 = plan.offset_us(2) - plan.offset_us(1);
        assert_eq!(d1, d2);
        Ok(())
    }

    #[test]
    fn short_dataset_is_replayed_whole_and_ties_fall_back_to_rank() -> Result<()> {
        let plan = Compression::plan(&[0, 1_000, 2_000, 3_000], 2.0, 60_000_000)?;
        assert_eq!(plan.window_us, 2_000_000);
        assert_eq!(plan.offset_us(3), 2_000_000);
        let tied = Compression::plan(&[5, 5, 5, 5], 2.0, 1_000_000)?;
        assert!(tied.by_rank);
        assert_eq!(tied.offset_us(1), 500_000);
        // Minute-resolution ties are spread over the minute.
        let minutes = Compression::plan(&[0, 0, 0, 0, 60_000, 60_000], 4.0, 1_000_000)?;
        assert_eq!(
            (0..5).map(|i| minutes.offset_us(i)).collect::<Vec<_>>(),
            [0, 250_000, 500_000, 750_000, 1_000_000]
        );
        Ok(())
    }
}
