//! Event sources: the built-in synthetic generator and replays of the public synthetic
//! datasets (Sparkov for W1, IBM AML for W2). Every source yields events with a scheduled
//! offset from the run start; the label stays outside the message queue.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::{
    FraudError, Result,
    event::{Scheduled, Transfer, Txn},
};

pub mod ibm_aml;
pub mod inspect;
pub mod replay;
pub mod sparkov;
pub mod synthetic;

pub use synthetic::SyntheticConfig;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SourceKind {
    Synthetic,
    Sparkov,
    IbmAml,
}

impl SourceKind {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "synthetic" => Ok(Self::Synthetic),
            "sparkov" => Ok(Self::Sparkov),
            "ibm-aml" => Ok(Self::IbmAml),
            other => Err(FraudError::Config(format!(
                "unknown source {other:?} (synthetic | sparkov | ibm-aml)"
            ))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Synthetic => "synthetic",
            Self::Sparkov => "sparkov",
            Self::IbmAml => "ibm-aml",
        }
    }
}

/// Where replay sources read their files from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetPaths {
    /// Directory with `fraudTrain.csv` / `fraudTest.csv`.
    pub sparkov_dir: PathBuf,
    /// IBM AML transactions file used for replay (e.g. `HI-Small_Trans.csv`).
    pub ibm_aml_file: PathBuf,
}

impl DatasetPaths {
    pub fn defaults() -> Self {
        let home = std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map_or_else(|| PathBuf::from("."), PathBuf::from);
        Self {
            sparkov_dir: home.join("datasets").join("sparkov"),
            ibm_aml_file: home
                .join("datasets")
                .join("ibm-aml")
                .join("HI-Small_Trans.csv"),
        }
    }

    pub fn sparkov_replay(&self) -> PathBuf {
        self.sparkov_dir.join("fraudTest.csv")
    }

    pub fn sparkov_history(&self) -> PathBuf {
        self.sparkov_dir.join("fraudTrain.csv")
    }
}

pub type TxnStream = Box<dyn Iterator<Item = Scheduled<Txn>> + Send>;
pub type TransferStream = Box<dyn Iterator<Item = Scheduled<Transfer>> + Send>;

/// W1 events for a run of `duration_us` at about `rate` events per second.
pub fn w1_stream(
    kind: SourceKind,
    synthetic: &SyntheticConfig,
    paths: &DatasetPaths,
    rate: f64,
    duration_us: u64,
) -> Result<TxnStream> {
    match kind {
        SourceKind::Synthetic => Ok(Box::new(synthetic::TxnGenerator::new(
            synthetic.clone(),
            rate,
            duration_us,
        ))),
        SourceKind::Sparkov => {
            let rows = sparkov::read(&paths.sparkov_replay())?;
            Ok(Box::new(
                replay::compress(rows, rate, duration_us)?.into_iter(),
            ))
        }
        SourceKind::IbmAml => Err(FraudError::Config(
            "ibm-aml is a W2 source (use --workload w2)".into(),
        )),
    }
}

/// W2 events for a run of `duration_us` at about `rate` events per second.
pub fn w2_stream(
    kind: SourceKind,
    synthetic: &SyntheticConfig,
    paths: &DatasetPaths,
    rate: f64,
    duration_us: u64,
) -> Result<TransferStream> {
    match kind {
        SourceKind::Synthetic => Ok(Box::new(synthetic::TransferGenerator::new(
            synthetic.clone(),
            rate,
            duration_us,
        ))),
        SourceKind::IbmAml => Ok(Box::new(
            ibm_aml::read_for_replay(&paths.ibm_aml_file, rate, duration_us)?.into_iter(),
        )),
        SourceKind::Sparkov => Err(FraudError::Config(
            "sparkov is a W1 source (use --workload w1)".into(),
        )),
    }
}

/// Historical W1 events used to compute long-term profiles and training features
/// (original timestamps, no compression).
pub fn w1_history(
    kind: SourceKind,
    synthetic: &SyntheticConfig,
    paths: &DatasetPaths,
) -> Result<Vec<Scheduled<Txn>>> {
    match kind {
        SourceKind::Synthetic => Ok(synthetic::history(synthetic)),
        SourceKind::Sparkov => Ok(sparkov::read(&paths.sparkov_history())?
            .into_iter()
            .map(|r| Scheduled {
                offset_us: 0,
                event: r.event,
                label: r.label,
            })
            .collect()),
        SourceKind::IbmAml => Err(FraudError::Config("ibm-aml has no W1 history".into())),
    }
}

/// 63-bit FNV-1a hash: the deterministic string → integer ID mapping used by replays.
pub fn fnv63(s: &str) -> i64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h & 0x7fff_ffff_ffff_ffff) as i64
}

/// Parse a decimal amount string into integer cents, rounding half away from zero.
/// Accepts plain decimals (`3697.34`, `0.006432`) and scientific notation (`1.4e-05`).
pub fn parse_cents(raw: &str) -> Result<i64> {
    let s = raw.trim();
    let bad = || FraudError::Data(format!("invalid amount {raw:?}"));
    if s.contains(['e', 'E']) {
        let v: f64 = s.parse().map_err(|_| bad())?;
        if !v.is_finite() {
            return Err(bad());
        }
        return Ok((v * 100.0).round() as i64);
    }
    let (neg, body) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s),
    };
    let (int_part, frac_part) = body.split_once('.').unwrap_or((body, ""));
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(bad());
    }
    if !int_part.chars().all(|c| c.is_ascii_digit())
        || !frac_part.chars().all(|c| c.is_ascii_digit())
    {
        return Err(bad());
    }
    let int: i64 = if int_part.is_empty() {
        0
    } else {
        int_part.parse().map_err(|_| bad())?
    };
    let digit = |i: usize| -> i64 {
        frac_part
            .as_bytes()
            .get(i)
            .map_or(0, |b| i64::from(b - b'0'))
    };
    let mut cents = int
        .checked_mul(100)
        .and_then(|v| v.checked_add(digit(0) * 10 + digit(1)))
        .ok_or_else(bad)?;
    if digit(2) >= 5 {
        cents += 1;
    }
    Ok(if neg { -cents } else { cents })
}

/// Resolve `~/...` against the home directory.
pub fn expand_home(p: &Path) -> PathBuf {
    if let Ok(rest) = p.strip_prefix("~")
        && let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
    {
        return PathBuf::from(home).join(rest);
    }
    p.to_path_buf()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cents_parsing() -> Result<()> {
        assert_eq!(parse_cents("3697.34")?, 369_734);
        assert_eq!(parse_cents("12")?, 1_200);
        assert_eq!(parse_cents("0.006432")?, 1);
        assert_eq!(parse_cents("0.004")?, 0);
        assert_eq!(parse_cents("1.005")?, 101);
        assert_eq!(parse_cents(".5")?, 50);
        assert_eq!(parse_cents("1.4e-05")?, 0);
        assert_eq!(parse_cents("2.5E3")?, 250_000);
        assert_eq!(parse_cents("-4.10")?, -410);
        assert!(parse_cents("abc").is_err());
        assert!(parse_cents("").is_err());
        Ok(())
    }

    #[test]
    fn fnv_is_stable() {
        assert_eq!(fnv63(""), 0x4bf2_9ce4_8422_2325);
        assert_eq!(
            fnv63("fraud_Rippin, Kub and Mann"),
            fnv63("fraud_Rippin, Kub and Mann")
        );
        assert_ne!(fnv63("a"), fnv63("b"));
    }
}
