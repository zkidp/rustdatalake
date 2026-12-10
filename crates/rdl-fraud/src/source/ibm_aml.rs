//! IBM AML transactions (Kaggle `ealtman2019/ibm-transactions-for-anti-money-laundering-aml`,
//! data under CDLA-Sharing-1.0) → W2 `transfer`.
//!
//! Columns are positional (the header repeats `Account`): 0 `Timestamp` (`%Y/%m/%d %H:%M`,
//! read as UTC), 1 `From Bank`, 2 from `Account`, 3 `To Bank`, 4 to `Account`,
//! 5 `Amount Received`, 6 `Receiving Currency`, 7 `Amount Paid`, 8 `Payment Currency`,
//! 9 `Payment Format`, 10 `Is Laundering`.
//!
//! Mapping:
//! - `from_bank` / `to_bank` = bank code as integer
//! - account → `(bank << 36) | hex(account)` when the account is at most 9 hex digits and the
//!   bank fits in 26 bits; otherwise `(FNV-1a-63("bank:account") & (2^62 - 1)) | 2^62`
//! - `amount_cents` = `Amount Paid` in cents; `currency` = `Payment Currency`;
//!   `payment_format` = `Payment Format`; label = `Is Laundering`

use std::{
    fs::File,
    io::{BufReader, Read},
    path::Path,
};

use chrono::NaiveDateTime;

use super::{
    fnv63, parse_cents,
    replay::{ReplayRow, Retime, offset_us},
};
use crate::{
    FraudError, Result,
    event::{Label, Scheduled, Transfer},
};

pub fn map_account(bank: i64, account: &str) -> i64 {
    let a = account.trim();
    if (1..=9).contains(&a.len())
        && (0..(1 << 26)).contains(&bank)
        && let Ok(v) = i64::from_str_radix(a, 16)
    {
        return (bank << 36) | v;
    }
    (fnv63(&format!("{bank}:{a}")) & ((1 << 62) - 1)) | (1 << 62)
}

fn parse_time(s: &str) -> Option<i64> {
    NaiveDateTime::parse_from_str(s.trim(), "%Y/%m/%d %H:%M")
        .ok()
        .map(|t| t.and_utc().timestamp_millis())
}

fn reader<R: Read>(r: R) -> csv::Reader<R> {
    csv::ReaderBuilder::new().has_headers(true).from_reader(r)
}

fn parse_row(rec: &csv::StringRecord, line: usize) -> Result<ReplayRow<Transfer>> {
    if rec.len() < 11 {
        return Err(FraudError::Data(format!(
            "IBM AML row {line}: expected 11 columns, got {}",
            rec.len()
        )));
    }
    let f = |i: usize| rec.get(i).unwrap_or("").trim();
    let err = |what: &str| FraudError::Data(format!("IBM AML row {line}: invalid {what}"));
    let t = parse_time(f(0)).ok_or_else(|| err("Timestamp"))?;
    let from_bank: i64 = f(1).parse().map_err(|_| err("From Bank"))?;
    let to_bank: i64 = f(3).parse().map_err(|_| err("To Bank"))?;
    let laundering = f(10) == "1";
    Ok(ReplayRow {
        orig_ms: t,
        event: Transfer {
            transfer_id: 0,
            event_time: t,
            from_account: map_account(from_bank, f(2)),
            to_account: map_account(to_bank, f(4)),
            from_bank,
            to_bank,
            amount_cents: parse_cents(f(7)).map_err(|_| err("Amount Paid"))?,
            currency: f(8).to_owned(),
            payment_format: f(9).to_owned(),
        },
        label: Label {
            id: 0,
            is_fraud: laundering,
            fraud_type: if laundering { "laundering" } else { "none" }.into(),
            scenario_id: 0,
            step: 0,
            original_id: format!("{}:{}->{}:{}@{}", f(1), f(2), f(3), f(4), f(0)),
        },
    })
}

/// Stream every row of a file in file order (`line` is the 1-based CSV line number).
pub fn for_each_row(path: &Path, mut f: impl FnMut(usize, ReplayRow<Transfer>)) -> Result<u64> {
    let file = File::open(path).map_err(|e| FraudError::io(path, e))?;
    let mut n = 0;
    for (i, rec) in reader(BufReader::new(file)).records().enumerate() {
        f(i + 2, parse_row(&rec?, i + 2)?);
        n += 1;
    }
    Ok(n)
}

/// Parse every row (small files and tests).
pub fn parse<R: Read>(r: R) -> Result<Vec<ReplayRow<Transfer>>> {
    let mut rd = reader(r);
    let mut out = Vec::new();
    for (i, rec) in rd.records().enumerate() {
        out.push(parse_row(&rec?, i + 2)?);
    }
    Ok(out)
}

/// Two passes over a possibly large file: the first finds the row count and time span (which
/// define the native rate), the second keeps only rows whose compressed offset falls inside
/// the run. Memory is bounded by the replayed prefix, not the file.
pub fn read_for_replay(
    path: &Path,
    rate: f64,
    duration_us: u64,
) -> Result<Vec<Scheduled<Transfer>>> {
    let open = || -> Result<BufReader<File>> {
        Ok(BufReader::new(
            File::open(path).map_err(|e| FraudError::io(path, e))?,
        ))
    };
    let (mut n, mut t0, mut t1) = (0u64, i64::MAX, i64::MIN);
    for (i, rec) in reader(open()?).records().enumerate() {
        let rec = rec?;
        let t = parse_time(rec.get(0).unwrap_or(""))
            .ok_or_else(|| FraudError::Data(format!("IBM AML row {}: invalid Timestamp", i + 2)))?;
        n += 1;
        t0 = t0.min(t);
        t1 = t1.max(t);
    }
    if n == 0 {
        return Err(FraudError::Data(format!("{} is empty", path.display())));
    }
    replay_rows(reader(open()?), n, t0, t1 - t0, rate, duration_us)
}

fn replay_rows<R: Read>(
    mut rd: csv::Reader<R>,
    n: u64,
    t0: i64,
    span: i64,
    rate: f64,
    duration_us: u64,
) -> Result<Vec<Scheduled<Transfer>>> {
    let mut kept: Vec<(u64, usize, ReplayRow<Transfer>)> = Vec::new();
    for (i, rec) in rd.records().enumerate() {
        let rec = rec?;
        let row = parse_row(&rec, i + 2)?;
        let off = if span > 0 {
            offset_us(row.orig_ms, t0, n, span, rate)
        } else {
            (i as f64 * 1e6 / rate) as u64
        };
        if off < duration_us {
            kept.push((off, i, row));
        }
    }
    kept.sort_by_key(|(off, i, _)| (*off, *i));
    Ok(kept
        .into_iter()
        .enumerate()
        .map(|(seq, (off, _, mut row))| {
            let id = seq as i64 + 1;
            row.event.set_id(id);
            row.event.set_time((off / 1000) as i64);
            row.label.id = id;
            Scheduled {
                offset_us: off,
                event: row.event,
                label: row.label,
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = include_str!("../../tests/fixtures/ibm_aml_sample.csv");

    #[test]
    fn parses_and_maps_hand_made_sample() -> Result<()> {
        let rows = parse(SAMPLE.as_bytes())?;
        assert_eq!(rows.len(), 20);
        let r0 = &rows[0];
        assert_eq!(r0.event.from_bank, 10);
        assert_eq!(r0.event.from_account, (10 << 36) | 0x0008_000A_0001);
        assert_eq!(r0.event.from_account, r0.event.to_account);
        assert_eq!(r0.event.amount_cents, 369_734);
        assert_eq!(r0.event.currency, "US Dollar");
        assert_eq!(r0.event.payment_format, "Reinvestment");
        assert_eq!(r0.orig_ms, 1_661_991_600_000); // 2022-09-01 00:20 UTC
        assert_eq!(rows.iter().filter(|r| r.label.is_fraud).count(), 5);
        // Non-hex account falls back to the hashed range.
        let odd = &rows[16];
        assert!(odd.event.from_account >= 1 << 62);
        // Same account in two banks maps to two IDs.
        assert_ne!(map_account(1, "8000A0028"), map_account(2, "8000A0028"));
        // Tiny amounts round to cents.
        assert_eq!(rows[10].event.amount_cents, 0);
        assert_eq!(rows[15].event.amount_cents, 1);
        Ok(())
    }

    #[test]
    fn replay_prefix_is_time_ordered_and_bounded() -> Result<()> {
        let all = parse(SAMPLE.as_bytes())?;
        let t0 = all.iter().map(|r| r.orig_ms).min().unwrap_or(0);
        let t1 = all.iter().map(|r| r.orig_ms).max().unwrap_or(0);
        // 20 rows over 60 min; at 1 event/s the replay lasts ~20 s. Keep the first 10 s.
        let out = replay_rows(reader(SAMPLE.as_bytes()), 20, t0, t1 - t0, 1.0, 10_000_000)?;
        assert!(!out.is_empty() && out.len() < 20);
        assert!(out.windows(2).all(|w| w[0].offset_us <= w[1].offset_us));
        assert_eq!(out[0].event.transfer_id, 1);
        assert_eq!(out[0].offset_us, 0);
        assert!(out.iter().all(|s| s.offset_us < 10_000_000));
        Ok(())
    }
}
