//! Dataset inspection (`rdl bench fraud inspect`): parse a whole file with the replay mapping
//! and report row counts, mapping results and anything that does not fit the mapping.

use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
};

use serde::Serialize;

use super::{ibm_aml, sparkov};
use crate::{Result, contract::SMALL_AMOUNT_CENTS};

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct SparkovStats {
    pub file: String,
    pub rows: u64,
    pub accounts: u64,
    pub merchants: u64,
    pub categories: u64,
    pub cities: u64,
    pub devices: u64,
    pub fraud_rows: u64,
    pub online_rows: u64,
    pub small_amount_rows: u64,
    pub min_amount_cents: i64,
    pub max_amount_cents: i64,
    pub first_time_ms: i64,
    pub last_time_ms: i64,
    /// Rows whose time is earlier than the previous row's (file order).
    pub rows_out_of_time_order: u64,
    /// Merchant names that map to the same `merchant_id` as a different name.
    pub merchant_id_collisions: u64,
}

pub fn sparkov(path: &Path) -> Result<SparkovStats> {
    let rows = sparkov::read(path)?;
    let mut s = SparkovStats {
        file: path.display().to_string(),
        rows: rows.len() as u64,
        min_amount_cents: i64::MAX,
        max_amount_cents: i64::MIN,
        first_time_ms: i64::MAX,
        last_time_ms: i64::MIN,
        ..SparkovStats::default()
    };
    let (mut accounts, mut merchants, mut cats, mut cities, mut devices) = (
        HashSet::new(),
        HashSet::new(),
        HashSet::new(),
        HashSet::new(),
        HashSet::new(),
    );
    let mut prev = i64::MIN;
    for r in &rows {
        let t = &r.event;
        accounts.insert(t.account_id);
        merchants.insert(t.merchant_id);
        cats.insert(t.category.clone());
        cities.insert(t.city_id);
        devices.insert(t.device_id);
        s.fraud_rows += u64::from(r.label.is_fraud);
        s.online_rows += u64::from(t.channel == "online");
        s.small_amount_rows += u64::from(t.amount_cents <= SMALL_AMOUNT_CENTS);
        s.min_amount_cents = s.min_amount_cents.min(t.amount_cents);
        s.max_amount_cents = s.max_amount_cents.max(t.amount_cents);
        s.first_time_ms = s.first_time_ms.min(r.orig_ms);
        s.last_time_ms = s.last_time_ms.max(r.orig_ms);
        s.rows_out_of_time_order += u64::from(r.orig_ms < prev);
        prev = r.orig_ms;
    }
    s.accounts = accounts.len() as u64;
    s.merchants = merchants.len() as u64;
    s.categories = cats.len() as u64;
    s.cities = cities.len() as u64;
    s.devices = devices.len() as u64;
    // Hash collisions: distinct names vs distinct ids (names are re-read from the file).
    let names = distinct_merchant_names(path)?;
    s.merchant_id_collisions = names.saturating_sub(s.merchants);
    Ok(s)
}

fn distinct_merchant_names(path: &Path) -> Result<u64> {
    let mut r = csv::Reader::from_path(path)?;
    let col = r
        .headers()?
        .iter()
        .position(|h| h == "merchant")
        .unwrap_or(usize::MAX);
    let mut names = HashSet::new();
    for rec in r.records() {
        if let Some(m) = rec?.get(col) {
            names.insert(m.to_owned());
        }
    }
    Ok(names.len() as u64)
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct IbmStats {
    pub file: String,
    pub rows: u64,
    pub accounts: u64,
    /// Accounts mapped with `(bank << 36) | hex(account)`.
    pub accounts_hex_mapped: u64,
    /// Accounts mapped with the hashed fallback (non-hex or too long).
    pub accounts_hash_mapped: u64,
    pub banks: u64,
    pub laundering_rows: u64,
    pub self_transfers: u64,
    pub currencies: BTreeMap<String, u64>,
    pub payment_formats: BTreeMap<String, u64>,
    pub zero_amount_rows: u64,
    pub structuring_range_rows: u64,
    pub first_time_ms: i64,
    pub last_time_ms: i64,
    pub rows_out_of_time_order: u64,
}

pub fn ibm_aml(path: &Path, structuring: (i64, i64)) -> Result<IbmStats> {
    let mut s = IbmStats {
        file: path.display().to_string(),
        first_time_ms: i64::MAX,
        last_time_ms: i64::MIN,
        ..IbmStats::default()
    };
    let (mut accounts, mut banks) = (HashSet::new(), HashSet::new());
    let mut prev = i64::MIN;
    s.rows = ibm_aml::for_each_row(path, |_, r| {
        let t = &r.event;
        accounts.insert(t.from_account);
        accounts.insert(t.to_account);
        banks.insert(t.from_bank);
        banks.insert(t.to_bank);
        s.laundering_rows += u64::from(r.label.is_fraud);
        s.self_transfers += u64::from(t.from_account == t.to_account);
        *s.currencies.entry(t.currency.clone()).or_default() += 1;
        *s.payment_formats
            .entry(t.payment_format.clone())
            .or_default() += 1;
        s.zero_amount_rows += u64::from(t.amount_cents == 0);
        s.structuring_range_rows +=
            u64::from(t.amount_cents >= structuring.0 && t.amount_cents < structuring.1);
        s.first_time_ms = s.first_time_ms.min(r.orig_ms);
        s.last_time_ms = s.last_time_ms.max(r.orig_ms);
        s.rows_out_of_time_order += u64::from(r.orig_ms < prev);
        prev = r.orig_ms;
    })?;
    s.accounts = accounts.len() as u64;
    s.accounts_hash_mapped = accounts.iter().filter(|a| **a >= 1 << 62).count() as u64;
    s.accounts_hex_mapped = s.accounts - s.accounts_hash_mapped;
    s.banks = banks.len() as u64;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name)
    }

    #[test]
    fn inspects_hand_made_samples() -> Result<()> {
        let s = sparkov(&fixture("sparkov_sample.csv"))?;
        assert_eq!(s.rows, 20);
        assert_eq!(s.accounts, 10);
        assert_eq!(s.fraud_rows, 3);
        assert_eq!(s.rows_out_of_time_order, 1);
        assert_eq!(s.merchant_id_collisions, 0);
        assert_eq!(s.min_amount_cents, 99);
        let i = ibm_aml(&fixture("ibm_aml_sample.csv"), (900_000, 1_000_000))?;
        assert_eq!(i.rows, 20);
        assert_eq!(i.laundering_rows, 5);
        assert_eq!(i.accounts_hash_mapped, 1);
        assert_eq!(i.self_transfers, 2);
        assert_eq!(i.structuring_range_rows, 3);
        assert_eq!(i.zero_amount_rows, 1);
        assert!(i.rows_out_of_time_order >= 1);
        Ok(())
    }
}
