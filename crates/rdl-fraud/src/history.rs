//! Long-term account profiles ("30-day" average amount, usual devices, usual cities).
//! Computed offline from historical events, saved as CSV, loaded into memory by the service.

use std::{
    collections::HashMap,
    fs::File,
    io::{BufReader, BufWriter},
    path::Path,
};

use serde::{Deserialize, Serialize};

use crate::{FraudError, Result, event::Txn};

/// How many devices / cities are kept per account.
pub const TOP_N: usize = 3;
/// Profiles cover the 30 days that end at the latest history event.
pub const PROFILE_WINDOW_MS: i64 = 30 * 86_400_000;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AccountProfile {
    pub account_id: i64,
    /// Integer mean of historical amounts (truncating division).
    pub avg_amount_cents: i64,
    /// Most frequent devices (count desc, id asc), at most [`TOP_N`].
    pub devices: Vec<i64>,
    pub cities: Vec<i64>,
}

#[derive(Default)]
struct Acc {
    n: i64,
    sum: i64,
    devices: HashMap<i64, u32>,
    cities: HashMap<i64, u32>,
}

fn top(counts: &HashMap<i64, u32>) -> Vec<i64> {
    let mut v: Vec<(i64, u32)> = counts.iter().map(|(k, c)| (*k, *c)).collect();
    v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    v.into_iter().take(TOP_N).map(|(k, _)| k).collect()
}

/// Profiles keyed by account.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Profiles {
    pub by_account: HashMap<i64, AccountProfile>,
}

impl Profiles {
    /// Aggregate the events of the last [`PROFILE_WINDOW_MS`] (relative to the latest event).
    pub fn compute<'a>(history: impl IntoIterator<Item = &'a Txn>) -> Self {
        let events: Vec<&Txn> = history.into_iter().collect();
        let Some(latest) = events.iter().map(|t| t.event_time).max() else {
            return Self::default();
        };
        let cutoff = latest - PROFILE_WINDOW_MS;
        let mut acc: HashMap<i64, Acc> = HashMap::new();
        for t in events.into_iter().filter(|t| t.event_time > cutoff) {
            let a = acc.entry(t.account_id).or_default();
            a.n += 1;
            a.sum += t.amount_cents;
            *a.devices.entry(t.device_id).or_default() += 1;
            *a.cities.entry(t.city_id).or_default() += 1;
        }
        let by_account = acc
            .into_iter()
            .map(|(id, a)| {
                (
                    id,
                    AccountProfile {
                        account_id: id,
                        avg_amount_cents: a.sum / a.n.max(1),
                        devices: top(&a.devices),
                        cities: top(&a.cities),
                    },
                )
            })
            .collect();
        Self { by_account }
    }

    pub fn get(&self, account_id: i64) -> Option<&AccountProfile> {
        self.by_account.get(&account_id)
    }

    pub fn len(&self) -> usize {
        self.by_account.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_account.is_empty()
    }

    /// CSV: `account_id,avg_amount_cents,devices,cities` with `;`-separated lists, sorted by id.
    pub fn save(&self, path: &Path) -> Result<()> {
        let file = File::create(path).map_err(|e| FraudError::io(path, e))?;
        let mut w = csv::Writer::from_writer(BufWriter::new(file));
        let mut ids: Vec<_> = self.by_account.keys().copied().collect();
        ids.sort_unstable();
        for id in ids {
            if let Some(p) = self.by_account.get(&id) {
                w.serialize(ProfileCsv::from(p))?;
            }
        }
        w.flush().map_err(|e| FraudError::io(path, e))?;
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Self> {
        let file = File::open(path).map_err(|e| FraudError::io(path, e))?;
        let mut r = csv::Reader::from_reader(BufReader::new(file));
        let mut by_account = HashMap::new();
        for row in r.deserialize::<ProfileCsv>() {
            let p = row?.into_profile()?;
            by_account.insert(p.account_id, p);
        }
        Ok(Self { by_account })
    }
}

#[derive(Serialize, Deserialize)]
struct ProfileCsv {
    account_id: i64,
    avg_amount_cents: i64,
    devices: String,
    cities: String,
}

fn join(v: &[i64]) -> String {
    v.iter().map(i64::to_string).collect::<Vec<_>>().join(";")
}

fn split(s: &str) -> Result<Vec<i64>> {
    s.split(';')
        .filter(|p| !p.is_empty())
        .map(|p| {
            p.parse()
                .map_err(|_| FraudError::Data(format!("bad id list entry {p:?}")))
        })
        .collect()
}

impl From<&AccountProfile> for ProfileCsv {
    fn from(p: &AccountProfile) -> Self {
        Self {
            account_id: p.account_id,
            avg_amount_cents: p.avg_amount_cents,
            devices: join(&p.devices),
            cities: join(&p.cities),
        }
    }
}

impl ProfileCsv {
    fn into_profile(self) -> Result<AccountProfile> {
        Ok(AccountProfile {
            account_id: self.account_id,
            avg_amount_cents: self.avg_amount_cents,
            devices: split(&self.devices)?,
            cities: split(&self.cities)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(account: i64, amount: i64, device: i64, city: i64) -> Txn {
        Txn {
            txn_id: 0,
            event_time: 0,
            account_id: account,
            merchant_id: 0,
            category: String::new(),
            amount_cents: amount,
            city_id: city,
            device_id: device,
            channel: String::new(),
        }
    }

    #[test]
    fn only_the_last_thirty_days_count() {
        let mut old = t(1, 1_000_000, 9, 9);
        old.event_time = 0;
        let mut recent = t(1, 100, 5, 5);
        recent.event_time = PROFILE_WINDOW_MS;
        let p = Profiles::compute(&[old, recent]);
        assert_eq!(p.get(1).map(|a| a.avg_amount_cents), Some(100));
        assert_eq!(p.get(1).map(|a| a.devices.clone()), Some(vec![5]));
    }

    #[test]
    fn compute_save_load_round_trip() -> Result<()> {
        let hist = vec![
            t(1, 100, 5, 9),
            t(1, 201, 5, 8),
            t(1, 300, 6, 8),
            t(1, 1, 7, 7),
            t(1, 1, 4, 6),
            t(2, 10, 1, 1),
        ];
        let p = Profiles::compute(&hist);
        let one = p.get(1).cloned();
        assert_eq!(
            one,
            Some(AccountProfile {
                account_id: 1,
                avg_amount_cents: 120,
                devices: vec![5, 4, 6],
                cities: vec![8, 6, 7],
            })
        );
        let dir = tempfile::tempdir().map_err(|e| FraudError::io("tempdir", e))?;
        let path = dir.path().join("profiles.csv");
        p.save(&path)?;
        assert_eq!(Profiles::load(&path)?, p);
        Ok(())
    }
}
