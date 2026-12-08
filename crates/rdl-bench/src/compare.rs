use std::{cmp::Ordering, fmt};

use serde::{Deserialize, Serialize};

/// Canonical logical type used for engine-agnostic result comparison.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ColumnType {
    /// Exact integer value (keys, counts, extracted years).
    Integer,
    /// Decimal or floating-point value compared with numeric tolerance.
    Numeric,
    /// Character string compared after trimming trailing whitespace.
    Text,
    /// ISO date string (`YYYY-MM-DD`) compared after trimming surrounding whitespace.
    Date,
    /// Fixed-point decimal compared exactly (no tolerance) after normalizing trailing zeros.
    /// Used by the bank workload, whose amounts are `DECIMAL` in both engines.
    Decimal,
}

/// Engine-agnostic cell representation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Cell {
    Null,
    Value(String),
}

/// Engine-agnostic tabular query output.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResultSet {
    pub columns: Vec<ColumnType>,
    pub rows: Vec<Vec<Cell>>,
}

impl ResultSet {
    pub fn new(columns: Vec<ColumnType>, rows: Vec<Vec<Cell>>) -> Self {
        Self { columns, rows }
    }
}

/// Whether row ordering is semantically significant (`ORDER BY` present).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrderMode {
    /// Compare rows in their exact returned order.
    Ordered,
    /// Sort both expected and actual rows canonically before comparing.
    Unordered,
}

/// Numeric comparison tolerance for [`ColumnType::Numeric`] columns.
///
/// Two finite numbers match when either:
/// - `|actual - expected| <= absolute`, OR
/// - `|actual - expected| <= relative * |expected|`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tolerance {
    pub relative: f64,
    pub absolute: f64,
}

impl Tolerance {
    pub const DEFAULT: Self = Self {
        relative: 1e-6,
        absolute: 0.01,
    };
}

impl Default for Tolerance {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Outcome of executing and validating a single query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryStatus {
    Match,
    Mismatch {
        /// 0-based row index of the first differing (or missing/extra) row.
        first_diff_row: usize,
        expected: String,
        actual: String,
    },
    Fail {
        error: String,
    },
}

impl QueryStatus {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Match => "MATCH",
            Self::Mismatch { .. } => "MISMATCH",
            Self::Fail { .. } => "FAIL",
        }
    }

    pub fn is_match(&self) -> bool {
        matches!(self, Self::Match)
    }
}

impl fmt::Display for QueryStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Match => f.write_str("MATCH"),
            Self::Mismatch {
                first_diff_row,
                expected,
                actual,
            } => write!(
                f,
                "MISMATCH(row={first_diff_row}, expected=[{expected}], actual=[{actual}])"
            ),
            Self::Fail { error } => write!(f, "FAIL({error})"),
        }
    }
}

/// Compare two [`ResultSet`] values using the default TPC-H tolerance (`1e-6` relative or `0.01` absolute).
///
/// Column types are taken from `expected.columns`, keeping comparison independent of the engine's
/// physical representation (e.g. DataFusion Arrow batches vs Spark SQL text output).
pub fn compare_results(expected: &ResultSet, actual: &ResultSet, order: OrderMode) -> QueryStatus {
    compare_results_with_tolerance(expected, actual, order, Tolerance::DEFAULT)
}

/// Compare two [`ResultSet`] values with an explicit [`Tolerance`].
pub fn compare_results_with_tolerance(
    expected: &ResultSet,
    actual: &ResultSet,
    order: OrderMode,
    tolerance: Tolerance,
) -> QueryStatus {
    let col_count = expected.columns.len();
    if actual.columns.len() != col_count {
        return QueryStatus::Mismatch {
            first_diff_row: 0,
            expected: format!("{col_count} columns"),
            actual: format!("{} columns", actual.columns.len()),
        };
    }

    for (idx, row) in expected.rows.iter().enumerate() {
        if row.len() != col_count {
            return QueryStatus::Fail {
                error: format!(
                    "expected row {idx} has {} cells, schema has {col_count}",
                    row.len()
                ),
            };
        }
    }
    for (idx, row) in actual.rows.iter().enumerate() {
        if row.len() != col_count {
            return QueryStatus::Fail {
                error: format!(
                    "actual row {idx} has {} cells, schema has {col_count}",
                    row.len()
                ),
            };
        }
    }

    let mut exp_indices: Vec<usize> = (0..expected.rows.len()).collect();
    let mut act_indices: Vec<usize> = (0..actual.rows.len()).collect();

    if order == OrderMode::Unordered {
        let exp_keys: Vec<Vec<SortCell>> = expected
            .rows
            .iter()
            .map(|row| row_sort_key(row, &expected.columns))
            .collect();
        let act_keys: Vec<Vec<SortCell>> = actual
            .rows
            .iter()
            .map(|row| row_sort_key(row, &expected.columns))
            .collect();
        exp_indices.sort_by(|&a, &b| cmp_sort_rows(&exp_keys[a], &exp_keys[b]));
        act_indices.sort_by(|&a, &b| cmp_sort_rows(&act_keys[a], &act_keys[b]));
    }

    let min_len = exp_indices.len().min(act_indices.len());
    for pos in 0..min_len {
        let exp_row = &expected.rows[exp_indices[pos]];
        let act_row = &actual.rows[act_indices[pos]];
        if !rows_match(exp_row, act_row, &expected.columns, tolerance) {
            return QueryStatus::Mismatch {
                first_diff_row: pos,
                expected: format_row(exp_row, &expected.columns),
                actual: format_row(act_row, &expected.columns),
            };
        }
    }

    if exp_indices.len() != act_indices.len() {
        let expected_desc = if min_len < exp_indices.len() {
            format_row(&expected.rows[exp_indices[min_len]], &expected.columns)
        } else {
            format!("<end of expected: {} rows>", exp_indices.len())
        };
        let actual_desc = if min_len < act_indices.len() {
            format_row(&actual.rows[act_indices[min_len]], &expected.columns)
        } else {
            format!("<end of actual: {} rows>", act_indices.len())
        };
        return QueryStatus::Mismatch {
            first_diff_row: min_len,
            expected: expected_desc,
            actual: actual_desc,
        };
    }

    QueryStatus::Match
}

fn rows_match(
    expected: &[Cell],
    actual: &[Cell],
    columns: &[ColumnType],
    tolerance: Tolerance,
) -> bool {
    expected
        .iter()
        .zip(actual.iter())
        .zip(columns.iter())
        .all(|((exp, act), &col_type)| cells_match(exp, act, col_type, tolerance))
}

fn cells_match(expected: &Cell, actual: &Cell, col_type: ColumnType, tolerance: Tolerance) -> bool {
    match (expected, actual) {
        (Cell::Null, Cell::Null) => true,
        (Cell::Null, Cell::Value(_)) | (Cell::Value(_), Cell::Null) => false,
        (Cell::Value(exp), Cell::Value(act)) => match col_type {
            ColumnType::Text => exp.trim_end() == act.trim_end(),
            ColumnType::Date => exp.trim() == act.trim(),
            ColumnType::Decimal => match (parse_decimal(exp), parse_decimal(act)) {
                (Some(e), Some(a)) => e == a,
                _ => false,
            },
            ColumnType::Integer => match (exp.trim().parse::<i128>(), act.trim().parse::<i128>()) {
                (Ok(e), Ok(a)) => e == a,
                _ => false,
            },
            ColumnType::Numeric => match (exp.trim().parse::<f64>(), act.trim().parse::<f64>()) {
                (Ok(e), Ok(a)) if e.is_finite() && a.is_finite() => {
                    let diff = (a - e).abs();
                    diff <= tolerance.absolute || diff <= tolerance.relative * e.abs()
                }
                _ => false,
            },
        },
    }
}

#[derive(Clone, Debug)]
enum SortCell {
    Null,
    Integer(i128),
    Numeric(f64),
    Decimal(i128),
    Text(String),
}

impl SortCell {
    fn rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Integer(_) => 1,
            Self::Numeric(_) => 2,
            Self::Decimal(_) => 2,
            Self::Text(_) => 3,
        }
    }

    fn cmp_key(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Integer(a), Self::Integer(b)) => a.cmp(b),
            (Self::Numeric(a), Self::Numeric(b)) => a.total_cmp(b),
            (Self::Decimal(a), Self::Decimal(b)) => a.cmp(b),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

fn row_sort_key(row: &[Cell], columns: &[ColumnType]) -> Vec<SortCell> {
    row.iter()
        .zip(columns.iter())
        .map(|(cell, &col_type)| match cell {
            Cell::Null => SortCell::Null,
            Cell::Value(raw) => match col_type {
                ColumnType::Integer => raw
                    .trim()
                    .parse::<i128>()
                    .map_or_else(|_| SortCell::Text(raw.trim().to_owned()), SortCell::Integer),
                ColumnType::Numeric => raw.trim().parse::<f64>().map_or_else(
                    |_| SortCell::Text(raw.trim().to_owned()),
                    |v| SortCell::Numeric(if v == 0.0 { 0.0 } else { v }),
                ),
                ColumnType::Text => SortCell::Text(raw.trim_end().to_owned()),
                ColumnType::Date => SortCell::Text(raw.trim().to_owned()),
                ColumnType::Decimal => parse_decimal(raw)
                    .map_or_else(|| SortCell::Text(raw.trim().to_owned()), SortCell::Decimal),
            },
        })
        .collect()
}

/// Scale used to compare decimals exactly as integers.
const DECIMAL_COMPARE_SCALE: u32 = 12;

/// Parse a plain decimal string (`-123.4500`) into an integer scaled by 10^12. Exponent
/// notation and more than 12 fractional digits are rejected so they never compare equal by
/// accident.
fn parse_decimal(raw: &str) -> Option<i128> {
    let s = raw.trim();
    let (negative, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_part, frac_part) = digits.split_once('.').unwrap_or((digits, ""));
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let frac = frac_part.trim_end_matches('0');
    if frac.len() > DECIMAL_COMPARE_SCALE as usize {
        return None;
    }
    let mut value: i128 = 0;
    for b in int_part.bytes() {
        value = value.checked_mul(10)?.checked_add(i128::from(b - b'0'))?;
    }
    let mut scaled = value.checked_mul(10i128.pow(DECIMAL_COMPARE_SCALE))?;
    let mut unit = 10i128.pow(DECIMAL_COMPARE_SCALE);
    for b in frac.bytes() {
        unit /= 10;
        scaled = scaled.checked_add(i128::from(b - b'0') * unit)?;
    }
    Some(if negative { -scaled } else { scaled })
}

fn cmp_sort_rows(a: &[SortCell], b: &[SortCell]) -> Ordering {
    for (ca, cb) in a.iter().zip(b.iter()) {
        let ord = ca.cmp_key(cb);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

fn format_row(row: &[Cell], columns: &[ColumnType]) -> String {
    row.iter()
        .zip(columns.iter())
        .map(|(cell, &col_type)| match cell {
            Cell::Null => "NULL".to_owned(),
            Cell::Value(s) => match col_type {
                ColumnType::Text => s.trim_end().to_owned(),
                ColumnType::Integer
                | ColumnType::Numeric
                | ColumnType::Date
                | ColumnType::Decimal => s.trim().to_owned(),
            },
        })
        .collect::<Vec<_>>()
        .join("|")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(values: &[Option<&str>]) -> Vec<Cell> {
        values
            .iter()
            .map(|v| match v {
                Some(s) => Cell::Value((*s).to_owned()),
                None => Cell::Null,
            })
            .collect()
    }

    #[test]
    fn ordered_exact_and_tolerance_match() {
        let cols = vec![
            ColumnType::Text,
            ColumnType::Integer,
            ColumnType::Numeric,
            ColumnType::Numeric,
            ColumnType::Date,
        ];
        let expected = ResultSet::new(
            cols.clone(),
            vec![row(&[
                Some("Supplier#1     "),
                Some("   1478493"),
                Some("55909065222.83"),
                Some("0.05"),
                Some("1995-03-05"),
            ])],
        );
        let actual = ResultSet::new(
            cols,
            vec![row(&[
                Some("Supplier#1"),
                Some("1478493"),
                Some("55909065222.827692"),
                Some("0.0499852958"),
                Some("1995-03-05"),
            ])],
        );
        assert_eq!(
            compare_results(&expected, &actual, OrderMode::Ordered),
            QueryStatus::Match
        );
    }

    #[test]
    fn preserves_leading_space_in_text_trims_trailing() {
        let cols = vec![ColumnType::Text];
        let expected = ResultSet::new(cols.clone(), vec![row(&[Some(" express comment   ")])]);
        let matching = ResultSet::new(cols.clone(), vec![row(&[Some(" express comment")])]);
        let missing_lead = ResultSet::new(cols, vec![row(&[Some("express comment")])]);

        assert_eq!(
            compare_results(&expected, &matching, OrderMode::Ordered),
            QueryStatus::Match
        );
        assert!(matches!(
            compare_results(&expected, &missing_lead, OrderMode::Ordered),
            QueryStatus::Mismatch {
                first_diff_row: 0,
                ..
            }
        ));
    }

    #[test]
    fn numeric_tolerance_boundaries() {
        let cols = vec![ColumnType::Numeric];
        // Within absolute tolerance 0.01 (even though relative error > 1e-6)
        let exp = ResultSet::new(cols.clone(), vec![row(&[Some("1.00")])]);
        let act_ok = ResultSet::new(cols.clone(), vec![row(&[Some("1.005")])]);
        assert_eq!(
            compare_results(&exp, &act_ok, OrderMode::Ordered),
            QueryStatus::Match
        );

        // Exceeds both absolute (0.01) and relative (1e-6 * 1.0)
        let act_bad = ResultSet::new(cols.clone(), vec![row(&[Some("1.02")])]);
        assert!(matches!(
            compare_results(&exp, &act_bad, OrderMode::Ordered),
            QueryStatus::Mismatch {
                first_diff_row: 0,
                ..
            }
        ));

        // Large value within relative tolerance 1e-6 (diff = 50 <= 1e-6 * 1e8 = 100)
        let exp_big = ResultSet::new(cols.clone(), vec![row(&[Some("100000000.00")])]);
        let act_big_ok = ResultSet::new(cols.clone(), vec![row(&[Some("100000050.00")])]);
        assert_eq!(
            compare_results(&exp_big, &act_big_ok, OrderMode::Ordered),
            QueryStatus::Match
        );

        // Large value exceeding relative tolerance (diff = 200 > 100)
        let act_big_bad = ResultSet::new(cols.clone(), vec![row(&[Some("100000200.00")])]);
        assert!(matches!(
            compare_results(&exp_big, &act_big_bad, OrderMode::Ordered),
            QueryStatus::Mismatch {
                first_diff_row: 0,
                ..
            }
        ));

        // NaN must never match
        let act_nan = ResultSet::new(cols, vec![row(&[Some("NaN")])]);
        assert!(matches!(
            compare_results(&exp, &act_nan, OrderMode::Ordered),
            QueryStatus::Mismatch {
                first_diff_row: 0,
                ..
            }
        ));
    }

    #[test]
    fn unordered_sorts_by_typed_key_while_ordered_preserves_order() {
        let cols = vec![ColumnType::Integer, ColumnType::Text];
        let expected = ResultSet::new(
            cols.clone(),
            vec![
                row(&[Some("2"), Some("two")]),
                row(&[Some("10"), Some("ten")]),
            ],
        );
        let reversed = ResultSet::new(
            cols,
            vec![
                row(&[Some("10"), Some("ten")]),
                row(&[Some("2"), Some("two")]),
            ],
        );

        assert_eq!(
            compare_results(&expected, &reversed, OrderMode::Unordered),
            QueryStatus::Match
        );
        assert!(matches!(
            compare_results(&expected, &reversed, OrderMode::Ordered),
            QueryStatus::Mismatch {
                first_diff_row: 0,
                ..
            }
        ));
    }

    #[test]
    fn row_count_and_null_mismatches_are_reported() {
        let cols = vec![ColumnType::Integer];
        let expected = ResultSet::new(cols.clone(), vec![row(&[Some("1")]), row(&[None])]);
        let short = ResultSet::new(cols.clone(), vec![row(&[Some("1")])]);
        let non_null = ResultSet::new(cols, vec![row(&[Some("1")]), row(&[Some("0")])]);

        assert!(matches!(
            compare_results(&expected, &short, OrderMode::Ordered),
            QueryStatus::Mismatch {
                first_diff_row: 1,
                ..
            }
        ));
        assert!(matches!(
            compare_results(&expected, &non_null, OrderMode::Ordered),
            QueryStatus::Mismatch {
                first_diff_row: 1,
                ..
            }
        ));
    }
}

#[cfg(test)]
mod decimal_tests {
    use super::*;

    fn rs(values: &[&str]) -> ResultSet {
        ResultSet::new(
            vec![ColumnType::Decimal],
            values
                .iter()
                .map(|v| vec![Cell::Value((*v).to_owned())])
                .collect(),
        )
    }

    #[test]
    fn decimal_compares_exactly_and_ignores_trailing_zeros() {
        assert_eq!(parse_decimal("-12.3400"), Some(-12_340_000_000_000));
        assert_eq!(parse_decimal("0.00"), parse_decimal("-0"));
        assert_eq!(parse_decimal("1E3"), None);
        assert_eq!(
            compare_results(
                &rs(&["1.50", "2"]),
                &rs(&["2.00", "1.5"]),
                OrderMode::Unordered
            ),
            QueryStatus::Match
        );
        // A one-cent difference is a mismatch even on a large amount (no tolerance).
        assert!(matches!(
            compare_results(
                &rs(&["123456789012.01"]),
                &rs(&["123456789012.02"]),
                OrderMode::Ordered
            ),
            QueryStatus::Mismatch { .. }
        ));
    }
}
