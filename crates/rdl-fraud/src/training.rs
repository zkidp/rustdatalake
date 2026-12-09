//! Offline feature extraction for model training (`rdl bench fraud features`) and long-term
//! profile files (`rdl bench fraud profiles`). Features are those the decision service would
//! see with perfect freshness: every earlier event (replay order) is already in the buckets.

use std::{fs::File, io::BufWriter, path::Path};

use crate::{
    FraudError, Result, contract,
    event::{Scheduled, Txn},
    features::{BucketRange, MODEL_FEATURES, merge_windows, model_vector},
    history::Profiles,
    reference::{AlertThresholds, RefState},
    source::{self, DatasetPaths, SourceKind, SyntheticConfig, synthetic::TxnGenerator},
    store::ref_snapshot,
};

/// Base epoch for synthetic training data (relative times are added to it).
pub const SYNTHETIC_TRAIN_EPOCH_MS: i64 = 1_764_547_200_000; // 2025-12-01T00:00:00Z

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Split {
    Train,
    Test,
}

impl Split {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "train" => Ok(Self::Train),
            "test" => Ok(Self::Test),
            o => Err(FraudError::Config(format!(
                "unknown split {o:?} (train | test)"
            ))),
        }
    }
}

/// Profiles for a W1 source, from its history.
pub fn profiles_for(
    kind: SourceKind,
    synthetic: &SyntheticConfig,
    paths: &DatasetPaths,
) -> Result<Profiles> {
    let hist = source::w1_history(kind, synthetic, paths)?;
    Ok(Profiles::compute(hist.iter().map(|s| &s.event)))
}

/// Events (absolute times, replay order) for a split.
fn split_events(
    kind: SourceKind,
    synthetic: &SyntheticConfig,
    paths: &DatasetPaths,
    split: Split,
    synthetic_events: u64,
) -> Result<Vec<Scheduled<Txn>>> {
    match kind {
        SourceKind::Synthetic => {
            // Train and test use different seeds; 1000 events/s laid out from a fixed epoch.
            let cfg = SyntheticConfig {
                seed: synthetic.seed
                    ^ if split == Split::Train {
                        0x7472
                    } else {
                        0x7465
                    },
                ..synthetic.clone()
            };
            let rate = 1_000.0;
            let dur = ((synthetic_events as f64 / rate) * 1e6) as u64 + 1_000_000;
            Ok(TxnGenerator::new(cfg, rate, dur)
                .take(synthetic_events as usize)
                .map(|mut s| {
                    s.event.event_time += SYNTHETIC_TRAIN_EPOCH_MS;
                    s
                })
                .collect())
        }
        SourceKind::Sparkov => {
            let path = match split {
                Split::Train => paths.sparkov_history(),
                Split::Test => paths.sparkov_replay(),
            };
            let mut rows = source::sparkov::read(&path)?;
            rows.sort_by_key(|r| r.orig_ms);
            Ok(rows
                .into_iter()
                .enumerate()
                .map(|(i, mut r)| {
                    r.event.txn_id = i as i64 + 1;
                    r.label.id = r.event.txn_id;
                    Scheduled {
                        offset_us: 0,
                        event: r.event,
                        label: r.label,
                    }
                })
                .collect())
        }
        SourceKind::IbmAml => Err(FraudError::Config("ibm-aml has no W1 features".into())),
    }
}

/// Write `<20 model features>,label` rows.
pub fn write_features(
    kind: SourceKind,
    synthetic: &SyntheticConfig,
    paths: &DatasetPaths,
    split: Split,
    synthetic_events: u64,
    out: &Path,
) -> Result<u64> {
    let profiles = profiles_for(kind, synthetic, paths)?;
    let events = split_events(kind, synthetic, paths, split, synthetic_events)?;
    let file = File::create(out).map_err(|e| FraudError::io(out, e))?;
    let mut w = csv::Writer::from_writer(BufWriter::new(file));
    let mut header: Vec<&str> = MODEL_FEATURES.to_vec();
    header.push("label");
    w.write_record(&header)?;
    let mut state = RefState::new(AlertThresholds::default());
    let mut n = 0;
    for s in events {
        let t = &s.event;
        let range = BucketRange::for_event(t.event_time);
        let snap = ref_snapshot(
            &state,
            t.account_id,
            range,
            contract::day_start(t.event_time),
        );
        let wf = merge_windows(range, &snap);
        let x = model_vector(t, &wf, profiles.get(t.account_id));
        let mut rec: Vec<String> = x.iter().map(|v| format!("{v}")).collect();
        rec.push(if s.label.is_fraud { "1" } else { "0" }.into());
        w.write_record(&rec)?;
        state.apply_txn(t);
        n += 1;
    }
    w.flush().map_err(|e| FraudError::io(out, e))?;
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn synthetic_features_have_labels_and_twenty_columns() -> Result<()> {
        let cfg = SyntheticConfig {
            accounts: 2_000,
            merchants: 100,
            cities: 20,
            scenario_every: 20,
            history_events: 2_000,
            ..SyntheticConfig::default()
        };
        let dir = tempfile::tempdir().map_err(|e| FraudError::io("tmp", e))?;
        let out = dir.path().join("f.csv");
        let n = write_features(
            SourceKind::Synthetic,
            &cfg,
            &DatasetPaths::defaults(),
            Split::Train,
            3_000,
            &out,
        )?;
        assert_eq!(n, 3_000);
        let mut r = csv::Reader::from_path(&out)?;
        assert_eq!(r.headers()?.len(), 21);
        let rows: Vec<csv::StringRecord> = r.records().collect::<std::result::Result<_, _>>()?;
        assert_eq!(rows.len(), 3_000);
        assert!(rows.iter().any(|r| r.get(20) == Some("1")));
        // f32 values printed with Rust's shortest round-trip formatting parse back exactly.
        let v: f32 = rows[10]
            .get(0)
            .unwrap_or("x")
            .parse()
            .map_err(|_| FraudError::Data("parse".into()))?;
        assert!(v >= 1.0);
        Ok(())
    }
}
