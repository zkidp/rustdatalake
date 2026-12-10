//! Sparkov credit-card dataset (Kaggle `kartik2112/fraud-detection`, CC0) → W1 `txn`.
//!
//! Mapping (columns located by header name):
//! - `account_id`  = `cc_num` (integer, kept as is)
//! - `merchant_id` = FNV-1a-63(`merchant`)
//! - `category`    = `category` (kept as is)
//! - `amount_cents`= `amt` parsed as decimal, rounded half-up to cents
//! - `city_id`     = 1° grid cell of (`merch_lat`, `merch_long`):
//!   `(floor(lat) + 90) * 360 + (floor(long) + 180)`
//! - `device_id`   = FNV-1a-63(`"device:" + cc_num`) (the dataset has no device; one per card)
//! - `channel`     = `online` if `category` ends with `_net`, otherwise `pos`
//! - original time = `trans_date_trans_time` (`%Y-%m-%d %H:%M:%S`, read as UTC)
//! - label         = `is_fraud`; `trans_num` kept as `original_id`

use std::{fs::File, io::BufReader, path::Path};

use chrono::NaiveDateTime;

use super::{fnv63, parse_cents, replay::ReplayRow};
use crate::{
    FraudError, Result,
    event::{Label, Txn},
};

pub fn city_grid(lat: f64, long: f64) -> i64 {
    (lat.floor() as i64 + 90) * 360 + (long.floor() as i64 + 180)
}

pub fn channel_for(category: &str) -> &'static str {
    if category.ends_with("_net") {
        "online"
    } else {
        "pos"
    }
}

/// Read a Sparkov CSV (`fraudTrain.csv` or `fraudTest.csv`). Rows keep file order; event times
/// are the original epoch ms and IDs are 0 until a replay assigns them.
pub fn read(path: &Path) -> Result<Vec<ReplayRow<Txn>>> {
    let file = File::open(path).map_err(|e| FraudError::io(path, e))?;
    parse(BufReader::new(file))
}

pub fn parse<R: std::io::Read>(reader: R) -> Result<Vec<ReplayRow<Txn>>> {
    let mut r = csv::Reader::from_reader(reader);
    let headers = r.headers()?.clone();
    let col = |name: &str| -> Result<usize> {
        headers
            .iter()
            .position(|h| h == name)
            .ok_or_else(|| FraudError::Data(format!("Sparkov CSV has no `{name}` column")))
    };
    let (c_time, c_cc, c_merchant, c_category, c_amt, c_lat, c_long, c_trans, c_fraud) = (
        col("trans_date_trans_time")?,
        col("cc_num")?,
        col("merchant")?,
        col("category")?,
        col("amt")?,
        col("merch_lat")?,
        col("merch_long")?,
        col("trans_num")?,
        col("is_fraud")?,
    );
    let mut out = Vec::new();
    for (line, rec) in r.records().enumerate() {
        let rec = rec?;
        let field = |i: usize| rec.get(i).unwrap_or("").trim();
        let err =
            |what: &str| FraudError::Data(format!("Sparkov row {}: invalid {what}", line + 2));
        let t = NaiveDateTime::parse_from_str(field(c_time), "%Y-%m-%d %H:%M:%S")
            .map_err(|_| err("trans_date_trans_time"))?
            .and_utc()
            .timestamp_millis();
        let cc = field(c_cc);
        let account_id: i64 = cc.parse().map_err(|_| err("cc_num"))?;
        let lat: f64 = field(c_lat).parse().map_err(|_| err("merch_lat"))?;
        let long: f64 = field(c_long).parse().map_err(|_| err("merch_long"))?;
        let category = field(c_category).to_owned();
        let is_fraud = field(c_fraud) == "1";
        out.push(ReplayRow {
            orig_ms: t,
            event: Txn {
                txn_id: 0,
                event_time: t,
                account_id,
                merchant_id: fnv63(field(c_merchant)),
                channel: channel_for(&category).to_owned(),
                category,
                amount_cents: parse_cents(field(c_amt)).map_err(|_| err("amt"))?,
                city_id: city_grid(lat, long),
                device_id: fnv63(&format!("device:{cc}")),
            },
            label: Label {
                id: 0,
                is_fraud,
                fraud_type: if is_fraud { "fraud" } else { "none" }.into(),
                scenario_id: 0,
                step: 0,
                original_id: field(c_trans).to_owned(),
            },
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::replay;

    const SAMPLE: &str = include_str!("../../tests/fixtures/sparkov_sample.csv");

    #[test]
    fn parses_and_maps_hand_made_sample() -> Result<()> {
        let rows = parse(SAMPLE.as_bytes())?;
        assert_eq!(rows.len(), 20);
        let first = &rows[0];
        assert_eq!(first.event.account_id, 4_000_000_000_000_001);
        assert_eq!(first.event.amount_cents, 1_234);
        assert_eq!(first.event.category, "grocery_pos");
        assert_eq!(first.event.channel, "pos");
        assert_eq!(first.event.city_id, city_grid(40.5, -74.2));
        assert_eq!(first.event.merchant_id, fnv63("fraud_Test Merchant A"));
        assert_eq!(first.event.device_id, fnv63("device:4000000000000001"));
        assert_eq!(first.orig_ms, 1_546_300_818_000); // 2019-01-01 00:00:18 UTC
        assert_eq!(first.label.original_id, "t0001");
        assert!(!first.label.is_fraud);
        assert_eq!(rows.iter().filter(|r| r.label.is_fraud).count(), 3);
        assert!(rows.iter().any(|r| r.event.channel == "online"));
        // Replay keeps time order even though the sample has one out-of-order row.
        let out = replay::compress(rows, 100.0, u64::MAX)?;
        assert!(out.windows(2).all(|w| w[0].offset_us <= w[1].offset_us));
        assert_eq!(out.len(), 20);
        Ok(())
    }

    #[test]
    fn grid_and_channel() {
        assert_eq!(city_grid(0.0, 0.0), 90 * 360 + 180);
        assert_eq!(city_grid(-0.5, -0.5), 89 * 360 + 179);
        assert_eq!(channel_for("shopping_net"), "online");
        assert_eq!(channel_for("travel"), "pos");
    }
}
