use std::{fmt, ops::RangeInclusive, str::FromStr};

use serde::Serialize;

use crate::BenchError;

/// Benchmark workload (`rdl bench ... --workload tpch|bank`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Workload {
    /// The 22 TPC-H queries (default; behaviour and output unchanged since T14).
    #[default]
    Tpch,
    /// T29 simulated bank daily P&L job (P1–P12, fixed order).
    Bank,
}

impl Workload {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tpch => "tpch",
            Self::Bank => "bank",
        }
    }

    pub const fn query_ids(self) -> RangeInclusive<u8> {
        match self {
            Self::Tpch => 1..=22,
            Self::Bank => 1..=12,
        }
    }

    pub const fn query_count(self) -> usize {
        match self {
            Self::Tpch => 22,
            Self::Bank => 12,
        }
    }

    /// Name used in `queries.csv` (`q01`..`q22`, `p01`..`p12`).
    pub fn query_name(self, qid: u8) -> String {
        match self {
            Self::Tpch => format!("q{qid:02}"),
            Self::Bank => format!("p{qid:02}"),
        }
    }

    /// Label used on charts (`q01`..`q22`, `P1`..`P12`).
    pub fn query_label(self, qid: u8) -> String {
        match self {
            Self::Tpch => format!("q{qid:02}"),
            Self::Bank => format!("P{qid}"),
        }
    }

    /// Sub-directory of `bench/queries` holding the SQL files.
    pub const fn queries_subdir(self) -> &'static str {
        match self {
            Self::Tpch => "tpch",
            Self::Bank => "bank",
        }
    }

    /// Iceberg namespace holding the workload tables.
    pub const fn namespace(self) -> &'static str {
        match self {
            Self::Tpch => "demo",
            Self::Bank => rdl_loader::BANK_NAMESPACE,
        }
    }

    /// Human-readable workload title for reports.
    pub const fn title(self) -> &'static str {
        match self {
            Self::Tpch => "TPC-H",
            Self::Bank => "Bank daily P&L",
        }
    }

    /// Parse a `queries.csv` query name of this workload back into its id.
    pub fn parse_query_name(self, name: &str) -> Option<u8> {
        let prefix = match self {
            Self::Tpch => 'q',
            Self::Bank => 'p',
        };
        let rest = name.strip_prefix(prefix)?;
        if rest.len() != 2 || !rest.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let qid: u8 = rest.parse().ok()?;
        self.query_ids().contains(&qid).then_some(qid)
    }
}

impl fmt::Display for Workload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Workload {
    type Err = BenchError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "tpch" => Ok(Self::Tpch),
            "bank" => Ok(Self::Bank),
            other => Err(BenchError::Config(format!(
                "unknown workload `{other}` (expected tpch or bank)"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_names_round_trip() {
        assert_eq!(Workload::Tpch.query_name(7), "q07");
        assert_eq!(Workload::Bank.query_name(7), "p07");
        assert_eq!(Workload::Bank.query_label(12), "P12");
        assert_eq!(Workload::Bank.parse_query_name("p12"), Some(12));
        assert_eq!(Workload::Bank.parse_query_name("p13"), None);
        assert_eq!(Workload::Bank.parse_query_name("q01"), None);
        assert_eq!(Workload::Tpch.parse_query_name("q22"), Some(22));
        assert_eq!("bank".parse::<Workload>().ok(), Some(Workload::Bank));
        assert!("tpcds".parse::<Workload>().is_err());
    }
}
