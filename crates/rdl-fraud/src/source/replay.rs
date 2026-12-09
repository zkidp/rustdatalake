//! Proportional time compression for dataset replays.
//!
//! Rows are stably sorted by original time. With `n` rows spanning `span` ms in the dataset,
//! the native rate is `n / span`; a target rate `r` (events/s) gives the speed-up
//! `k = (r / 1000) / (n / span)` and each row is scheduled at `(t - t0) / k` after the run
//! start. Relative order (including ties) is preserved. IDs are re-assigned as the 1-based
//! replay sequence number; the original identifier is kept in the label.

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

/// Microsecond offset of each original time; `n_total` / `span_ms` describe the whole dataset.
pub fn offset_us(orig_ms: i64, t0: i64, n_total: u64, span_ms: i64, rate: f64) -> u64 {
    if span_ms <= 0 || n_total == 0 {
        return 0;
    }
    let native_per_ms = n_total as f64 / span_ms as f64;
    let target_per_ms = rate / 1000.0;
    let speedup = target_per_ms / native_per_ms;
    (((orig_ms - t0) as f64) * 1000.0 / speedup)
        .round()
        .max(0.0) as u64
}

/// Compress a full dataset (all rows in memory). Event times are set to the offset in ms
/// (relative); the loader adds the run start.
pub fn compress<E: Retime>(
    mut rows: Vec<ReplayRow<E>>,
    rate: f64,
    duration_us: u64,
) -> Result<Vec<Scheduled<E>>> {
    if rows.is_empty() {
        return Err(FraudError::Data("dataset is empty".into()));
    }
    if rate <= 0.0 {
        return Err(FraudError::Config("rate must be positive".into()));
    }
    rows.sort_by_key(|r| r.orig_ms);
    let t0 = rows[0].orig_ms;
    let span = rows[rows.len() - 1].orig_ms - t0;
    let n = rows.len() as u64;
    let mut out = Vec::new();
    for (i, mut r) in rows.into_iter().enumerate() {
        let off = if span > 0 {
            offset_us(r.orig_ms, t0, n, span, rate)
        } else {
            (i as f64 * 1e6 / rate) as u64
        };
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
        assert_eq!(offs, [0, 1_250, 1_250, 2_500, 5_000]);
        assert_eq!(out[3].event.event_time, 2);
        let ids: Vec<_> = out.iter().map(|s| s.event.txn_id).collect();
        assert_eq!(ids, [1, 2, 3, 4, 5]);
        // Truncation by duration: offsets 0, 750, 3000 µs; a 1000 µs run keeps two rows.
        let short = compress(
            vec![row(0, "a"), row(100_000, "b"), row(400_000, "c")],
            1000.0,
            1_000,
        )?;
        assert_eq!(short.len(), 2);
        Ok(())
    }
}
