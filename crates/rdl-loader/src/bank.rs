//! Simulated bank general-ledger dataset for the T29 daily P&L batch benchmark.
//!
//! Every name, identifier and amount is synthetic. No real bank, branch, customer or
//! public dataset is used. All values are derived from integer hashes of a fixed seed,
//! so the same parameters always produce byte-identical Arrow batches on every platform
//! (no floating point, no system RNG, no clock).

use std::{collections::HashMap, fmt, str::FromStr, sync::Arc};

use arrow_array::{
    ArrayRef, RecordBatch,
    builder::{
        BooleanBuilder, Date32Builder, Decimal128Builder, Int32Builder, Int64Builder, StringBuilder,
    },
};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

/// Default seed for `rdl seed bank-sf1` / `bank-sf10`.
pub const DEFAULT_BANK_SEED: u64 = 20_261_208;
/// Default Iceberg namespace of the bank dataset.
pub const BANK_NAMESPACE: &str = "bank";
/// Day 1 of the simulated ledger (2026-01-01, days since the Unix epoch).
pub const BANK_START_DATE: i32 = 20_454;
/// Number of posting days written by `rdl seed bank-*` (2026-01-01 .. 2026-03-31).
pub const BANK_BASE_DAYS: u32 = 90;
/// The appended "incremental" day used by the benchmark (2026-04-01).
pub const BANK_INCREMENTAL_DAY: u32 = 91;

pub(crate) const AMOUNT: DataType = DataType::Decimal128(18, 2);
const RATE: DataType = DataType::Decimal128(18, 6);
const WEIGHT: DataType = DataType::Decimal128(9, 6);
const ANNUAL_RATE: DataType = DataType::Decimal128(9, 6);
const DAILY_RATE: DataType = DataType::Decimal128(14, 12);
const CHUNK_ROWS: usize = 262_144;

/// Bank dataset scale. SF10 multiplies the customer accounts (and therefore the
/// ledger entries and balance snapshots); dimension tables keep their SF1 size.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum BankScale {
    #[default]
    Sf1,
    Sf10,
}

impl BankScale {
    pub const fn accounts(self) -> u64 {
        match self {
            Self::Sf1 => 1_000_000,
            Self::Sf10 => 10_000_000,
        }
    }
}

impl fmt::Display for BankScale {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Sf1 => "1",
            Self::Sf10 => "10",
        })
    }
}

impl FromStr for BankScale {
    type Err = crate::LoaderError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "1" => Ok(Self::Sf1),
            "10" => Ok(Self::Sf10),
            _ => Err(crate::LoaderError::InvalidBankScale),
        }
    }
}

/// Generation parameters. The rates are expressed per million to keep everything integer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BankParams {
    pub seed: u64,
    pub regions: u32,
    /// Branches excluding the head office (branch 0).
    pub branches: u32,
    pub accounts: u64,
    pub cost_centers: u32,
    /// Number of days kept in `account_balance` (the most recent ones).
    pub balance_days: u32,
    /// Fraction of ledger batches whose offset line is perturbed (P7 target), per million.
    pub unbalanced_batch_ppm: u64,
    /// Fraction of daily interest accruals that are skipped (P11 missing-accrual target), per million.
    pub missing_accrual_ppm: u64,
    /// Fraction of fee postings that hit a closed account (P11 anti-join target), per million.
    pub closed_account_fee_ppm: u64,
    /// Fraction of branch-days that carry one very large expense line, per million.
    pub large_amount_ppm: u64,
}

impl BankParams {
    pub fn for_scale(scale: BankScale, seed: u64) -> Self {
        Self {
            seed,
            regions: 10,
            branches: 500,
            accounts: scale.accounts(),
            cost_centers: 100,
            balance_days: 30,
            unbalanced_batch_ppm: 100,
            missing_accrual_ppm: 200,
            closed_account_fee_ppm: 500,
            large_amount_ppm: 2_000,
        }
    }

    /// Tiny fixture for unit tests: three branches, a few dozen accounts and high anomaly rates.
    pub fn tiny(seed: u64) -> Self {
        Self {
            seed,
            regions: 2,
            branches: 3,
            accounts: 400,
            cost_centers: 2,
            balance_days: 2,
            unbalanced_batch_ppm: 150_000,
            missing_accrual_ppm: 50_000,
            closed_account_fee_ppm: 50_000,
            large_amount_ppm: 100_000,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Deterministic integer hashing (SplitMix64 finalizer).

fn mix64(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Keyed hash of `(seed, tag, a, b, c)`.
fn h(seed: u64, tag: u64, a: u64, b: u64, c: u64) -> u64 {
    let mut x = mix64(seed ^ tag.wrapping_mul(0xA24B_AED4_963E_E407));
    x = mix64(x ^ a);
    x = mix64(x ^ b.rotate_left(21));
    mix64(x ^ c.rotate_left(42))
}

/// Uniform integer in `lo..=hi`.
fn range(x: u64, lo: i64, hi: i64) -> i64 {
    let span = (hi - lo + 1) as u64;
    lo + (x % span) as i64
}

fn hit_ppm(x: u64, ppm: u64) -> bool {
    x % 1_000_000 < ppm
}

const T_BRANCH: u64 = 1;
const T_ACCOUNT: u64 = 2;
const T_BALANCE: u64 = 3;
const T_ACCRUAL: u64 = 4;
const T_FEE: u64 = 5;
const T_OPEX: u64 = 6;
const T_IMPAIR: u64 = 7;
const T_OTHER: u64 = 8;
const T_HQ: u64 = 9;
const T_UNBAL: u64 = 10;
const T_FX: u64 = 11;
const T_FTP: u64 = 12;
const T_BUDGET: u64 = 13;
const T_ALLOC: u64 = 14;
const T_LARGE: u64 = 15;

// ---------------------------------------------------------------------------------------------
// Calendar helpers (proleptic Gregorian, days since 1970-01-01).

/// Days since the Unix epoch for a civil date (Howard Hinnant's algorithm).
pub fn days_from_civil(year: i32, month: u32, day: u32) -> i32 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = month as i32;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day as i32 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Date (days since epoch) of ledger day `day` (1-based).
pub const fn bank_date(day: u32) -> i32 {
    BANK_START_DATE + day as i32 - 1
}

/// Monday = 0 .. Sunday = 6.
fn weekday(date: i32) -> i32 {
    (date + 3).rem_euclid(7)
}

fn is_weekend(date: i32) -> bool {
    weekday(date) >= 5
}

// ---------------------------------------------------------------------------------------------
// Static dimension definitions.

const CURRENCIES: [&str; 5] = ["CNY", "USD", "EUR", "HKD", "JPY"];
/// Base CNY rate in micro-units (6 decimals).
const FX_BASE_MICRO: [i64; 5] = [1_000_000, 7_180_000, 7_830_000, 921_000, 48_200];

const PNL_CATEGORIES: [(&str, &str); 6] = [
    ("INTEREST_INCOME", "C"),
    ("INTEREST_EXPENSE", "D"),
    ("FEE_INCOME", "C"),
    ("OPERATING_EXPENSE", "D"),
    ("IMPAIRMENT_LOSS", "D"),
    ("OTHER_INCOME", "C"),
];
const CAT_II: usize = 0;
const CAT_IE: usize = 1;
const CAT_FEE: usize = 2;
const CAT_OPEX: usize = 3;
const CAT_IMP: usize = 4;
const CAT_OTHER: usize = 5;
/// Leaves per P&L category; the first `BUDGETED_LEAVES` of each category carry a budget.
const LEAVES_PER_CATEGORY: u32 = 16;
const BUDGETED_LEAVES: u32 = 7;
/// Budget is planned for months 1..=6 of 2026.
const BUDGET_MONTHS: i32 = 6;
const BUDGET_YEAR: i32 = 2026;

const GL_INTEREST_RECEIVABLE: i64 = 10;
const GL_CLEARING: i64 = 11;
const GL_LOAN_LOSS_ALLOWANCE: i64 = 12;
const GL_INTEREST_PAYABLE: i64 = 40;
const GL_ACCRUED_EXPENSES: i64 = 41;

fn pnl_leaf(category: usize, j: u32) -> i64 {
    105 + category as i64 * i64::from(LEAVES_PER_CATEGORY) + i64::from(j % LEAVES_PER_CATEGORY)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Line {
    CorpLoan,
    RetailLoan,
    Deposit,
    Wealth,
    Card,
}

impl Line {
    const ALL: [Self; 5] = [
        Self::CorpLoan,
        Self::RetailLoan,
        Self::Deposit,
        Self::Wealth,
        Self::Card,
    ];

    fn code(self) -> &'static str {
        match self {
            Self::CorpLoan => "CORP_LOAN",
            Self::RetailLoan => "RETAIL_LOAN",
            Self::Deposit => "DEPOSIT",
            Self::Wealth => "WEALTH",
            Self::Card => "CARD",
        }
    }

    fn ftp_direction(self) -> &'static str {
        match self {
            Self::CorpLoan | Self::RetailLoan | Self::Card => "ASSET",
            Self::Deposit => "LIABILITY",
            Self::Wealth => "NONE",
        }
    }
}

/// Product ids 1..=50, ten per product line in [`Line::ALL`] order.
fn product_line(product_id: i64) -> Line {
    Line::ALL[((product_id - 1) / 10) as usize]
}

/// Products 26..=30 are time deposits; loans accrue interest income.
fn interest_bearing(product_id: i64) -> bool {
    matches!(product_line(product_id), Line::CorpLoan | Line::RetailLoan)
        || (26..=30).contains(&product_id)
}

/// Contractual annual rate in parts per million.
fn product_rate_ppm(product_id: i64) -> i64 {
    let k = (product_id - 1) % 10;
    match product_line(product_id) {
        Line::CorpLoan => 38_000 + k * 700,
        Line::RetailLoan => 42_000 + k * 1_500,
        Line::Deposit if product_id >= 26 => 16_000 + (k - 5) * 2_000,
        Line::Deposit => 2_000,
        Line::Wealth | Line::Card => 0,
    }
}

/// Base balance in cents for a product line, before the per-account multiplier.
fn base_balance_cents(line: Line, time_deposit: bool) -> i64 {
    match line {
        Line::CorpLoan => 500_000_000,
        Line::RetailLoan => 30_000_000,
        Line::Deposit if time_deposit => 20_000_000,
        Line::Deposit => 3_000_000,
        Line::Wealth => 10_000_000,
        Line::Card => 1_000_000,
    }
}

const BALANCE_MULT_PERMILLE: [i64; 14] = [
    200, 260, 340, 440, 570, 740, 960, 1_250, 1_620, 2_100, 2_730, 3_550, 4_610, 5_000,
];

#[derive(Clone, Copy, Debug)]
struct Account {
    branch: u32,
    product: u8,
    tier: u8,
    status: u8,
    tenor: u8,
    currency: u8,
    open_date: i32,
    base_cents: i64,
}

const STATUS_ACTIVE: u8 = 0;
const STATUS_DORMANT: u8 = 1;
const STATUS_CLOSED: u8 = 2;
const STATUSES: [&str; 3] = ["ACTIVE", "DORMANT", "CLOSED"];
const TIERS: [&str; 4] = ["MASS", "AFFLUENT", "PRIVATE", "CORPORATE"];

#[derive(Default)]
struct BranchAccounts {
    /// Active interest-bearing accounts (indices into `Universe::accounts`), per currency.
    accrual: [Vec<u32>; 5],
    active: Vec<u32>,
    closed: Vec<u32>,
}

/// Precomputed dimensions shared by all generated tables.
struct Universe {
    params: BankParams,
    /// Integer branch weight, index = branch id (0 = head office, weight 0).
    weight: Vec<u64>,
    mean_weight: u64,
    accounts: Vec<Account>,
    by_branch: Vec<BranchAccounts>,
}

impl Universe {
    fn new(params: &BankParams) -> Self {
        let n = params.branches as usize;
        let mut weight = vec![0u64; n + 1];
        let mut cumulative = Vec::with_capacity(n);
        let mut total = 0u64;
        for (b, w) in weight.iter_mut().enumerate().skip(1) {
            // Long-tailed branch size: the largest branch is ~100x the smallest at SF1.
            *w = 10_000_000 / (b as u64 + 4);
            total += *w;
            cumulative.push(total);
        }
        let mean_weight = (total / n.max(1) as u64).max(1);

        let mut accounts = Vec::with_capacity(params.accounts as usize);
        let mut by_branch: Vec<BranchAccounts> =
            (0..=n).map(|_| BranchAccounts::default()).collect();
        for idx in 0..params.accounts {
            let x = |k: u64| h(params.seed, T_ACCOUNT, idx, k, 0);
            let pick = x(1) % total.max(1);
            let branch = cumulative.partition_point(|&c| c <= pick) as u32 + 1;
            // Product mix in per-100k units: corp loan 0.8%, retail loan 3%, demand deposit
            // 60%, time deposit 2.5%, wealth 16%, card 17.7%.
            let mix = x(2) % 100_000;
            let (first, count) = match mix {
                0..800 => (1, 10),
                800..3_800 => (11, 10),
                3_800..63_800 => (21, 5),
                63_800..66_300 => (26, 5),
                66_300..82_300 => (31, 10),
                _ => (41, 10),
            };
            let product = first + (x(3) % count) as i64;
            let line = product_line(product);
            let tier = if line == Line::CorpLoan {
                3
            } else {
                match x(4) % 100 {
                    0..80 => 0,
                    80..97 => 1,
                    _ => 2,
                }
            };
            let status = match x(5) % 100 {
                0..85 => STATUS_ACTIVE,
                85..95 => STATUS_DORMANT,
                _ => STATUS_CLOSED,
            };
            let tenor = if interest_bearing(product) {
                1 + (x(6) % 10) as u8
            } else {
                1
            };
            let currency = match x(7) % 1_000 {
                0..950 => 0,
                950..975 => 1,
                975..985 => 2,
                985..995 => 3,
                _ => 4,
            };
            let open_date = range(
                x(8),
                i64::from(days_from_civil(2010, 1, 1)),
                i64::from(days_from_civil(2025, 12, 31)),
            ) as i32;
            let mult = BALANCE_MULT_PERMILLE[(x(9) % BALANCE_MULT_PERMILLE.len() as u64) as usize];
            let base_cny = base_balance_cents(line, (26..=30).contains(&product)) * mult / 1_000;
            // Foreign-currency balances are held in their own currency.
            let base_cents = (base_cny * 1_000_000 / FX_BASE_MICRO[currency as usize]).max(100);
            let account = Account {
                branch,
                product: product as u8,
                tier,
                status,
                tenor,
                currency,
                open_date,
                base_cents,
            };
            let slot = &mut by_branch[branch as usize];
            let i = idx as u32;
            match status {
                STATUS_ACTIVE => {
                    slot.active.push(i);
                    if interest_bearing(product) {
                        slot.accrual[currency as usize].push(i);
                    }
                }
                STATUS_CLOSED => slot.closed.push(i),
                _ => {}
            }
            accounts.push(account);
        }
        Self {
            params: params.clone(),
            weight,
            mean_weight,
            accounts,
            by_branch,
        }
    }

    /// Branch weight relative to the mean, in permille.
    fn rel_permille(&self, branch: u32) -> i64 {
        (self.weight[branch as usize] * 1_000 / self.mean_weight).max(1) as i64
    }

    fn region_of(&self, branch: u32) -> i64 {
        if branch == 0 {
            0
        } else {
            1 + (h(self.params.seed, T_BRANCH, u64::from(branch), 1, 0)
                % u64::from(self.params.regions)) as i64
        }
    }

    /// End-of-day balance in account currency cents (±1% daily noise around the base).
    fn balance_cents(&self, idx: u32, day: u32) -> i64 {
        let acct = &self.accounts[idx as usize];
        let noise = range(
            h(
                self.params.seed,
                T_BALANCE,
                u64::from(idx),
                u64::from(day),
                0,
            ),
            -10_000,
            10_000,
        );
        acct.base_cents * (1_000_000 + noise) / 1_000_000
    }
}

// ---------------------------------------------------------------------------------------------
// Arrow schema helpers.

fn schema(fields: &[(&str, DataType, bool)]) -> SchemaRef {
    Arc::new(Schema::new(
        fields
            .iter()
            .zip(1u32..)
            .map(|((name, data_type, nullable), id)| {
                Field::new(*name, data_type.clone(), *nullable).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_owned(),
                    id.to_string(),
                )]))
            })
            .collect::<Vec<_>>(),
    ))
}

fn dec(data_type: &DataType, cap: usize) -> Decimal128Builder {
    Decimal128Builder::with_capacity(cap).with_data_type(data_type.clone())
}

fn finish(schema: &SchemaRef, columns: Vec<ArrayRef>) -> Result<RecordBatch, ArrowError> {
    RecordBatch::try_new(schema.clone(), columns)
}

/// Batch stream of one generated table.
pub type BankBatches<'a> = Box<dyn Iterator<Item = Result<RecordBatch, ArrowError>> + Send + 'a>;

/// One generated table: its schema and a lazily generated batch stream (the large fact
/// tables are produced one day / chunk at a time so SF10 never sits in memory).
pub struct BankTableData<'a> {
    pub schema: SchemaRef,
    pub batches: BankBatches<'a>,
}

impl BankTableData<'_> {
    /// Materialize all batches (tests and small tables only).
    pub fn collect(self) -> Result<Vec<RecordBatch>, ArrowError> {
        self.batches.collect()
    }
}

struct Built {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl Built {
    fn into_data<'a>(self) -> BankTableData<'a> {
        BankTableData {
            schema: self.schema,
            batches: Box::new(self.batches.into_iter().map(Ok)),
        }
    }
}

/// Bank tables in the order `rdl seed` writes them.
pub const BANK_TABLES: [&str; 13] = [
    "region",
    "branch",
    "gl_account",
    "product",
    "cost_center",
    "allocation_rule",
    "fx_rate",
    "ftp_rate",
    "budget",
    "account",
    "account_balance",
    "gl_entry",
    "pnl_daily",
];

/// Tables that receive rows when an extra posting day is appended.
pub const BANK_DAILY_TABLES: [&str; 4] = ["fx_rate", "ftp_rate", "account_balance", "gl_entry"];

/// Deterministic generator for the whole dataset.
pub struct BankGenerator {
    universe: Universe,
}

impl BankGenerator {
    pub fn new(params: &BankParams) -> Self {
        Self {
            universe: Universe::new(params),
        }
    }

    pub fn params(&self) -> &BankParams {
        &self.universe.params
    }

    /// Generate one full table for ledger days `1..=last_day`.
    pub fn table(&self, name: &str, last_day: u32) -> Result<BankTableData<'_>, ArrowError> {
        self.table_days(name, 1, last_day)
    }

    /// Generate the rows of `name` restricted to ledger days `first_day..=last_day`. Static
    /// dimension tables are generated in full when `first_day == 1` and are empty otherwise.
    pub fn table_days(
        &self,
        name: &str,
        first_day: u32,
        last_day: u32,
    ) -> Result<BankTableData<'_>, ArrowError> {
        let u = &self.universe;
        let static_table = first_day == 1;
        let built = match name {
            "region" => region(u, static_table)?,
            "branch" => branch(u, static_table)?,
            "gl_account" => gl_account(static_table)?,
            "product" => product(static_table)?,
            "cost_center" => cost_center(u, static_table)?,
            "allocation_rule" => allocation_rule(u, static_table)?,
            "budget" => budget(u, static_table)?,
            "pnl_daily" => Built {
                schema: pnl_daily_schema(),
                batches: Vec::new(),
            },
            "fx_rate" => fx_rate(u, first_day, last_day)?,
            "ftp_rate" => ftp_rate(u, first_day, last_day)?,
            "account" => return Ok(account(u, static_table)),
            "account_balance" => {
                // Balances keep only the most recent `balance_days` of the base ledger, plus
                // any explicitly appended day.
                let start = if static_table {
                    (last_day.saturating_sub(u.params.balance_days) + 1).max(1)
                } else {
                    first_day
                };
                return Ok(account_balance(u, start, last_day));
            }
            "gl_entry" => return Ok(gl_entry(u, first_day, last_day)),
            other => {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "unknown bank table `{other}`"
                )));
            }
        };
        Ok(built.into_data())
    }
}

fn empty(schema: SchemaRef) -> Result<Built, ArrowError> {
    Ok(Built {
        schema,
        batches: Vec::new(),
    })
}

fn region(u: &Universe, include: bool) -> Result<Built, ArrowError> {
    let schema = schema(&[
        ("region_id", DataType::Int64, false),
        ("region_code", DataType::Utf8, false),
        ("region_name", DataType::Utf8, false),
    ]);
    if !include {
        return empty(schema);
    }
    let mut id = Int64Builder::new();
    let mut code = StringBuilder::new();
    let mut name = StringBuilder::new();
    for r in 0..=i64::from(u.params.regions) {
        id.append_value(r);
        code.append_value(format!("R{r:02}"));
        if r == 0 {
            name.append_value("Head Office Region");
        } else {
            name.append_value(format!("Region {r:02}"));
        }
    }
    let batch = finish(
        &schema,
        vec![
            Arc::new(id.finish()),
            Arc::new(code.finish()),
            Arc::new(name.finish()),
        ],
    )?;
    Ok(Built {
        schema,
        batches: vec![batch],
    })
}

fn branch(u: &Universe, include: bool) -> Result<Built, ArrowError> {
    let schema = schema(&[
        ("branch_id", DataType::Int64, false),
        ("branch_code", DataType::Utf8, false),
        ("branch_name", DataType::Utf8, false),
        ("region_id", DataType::Int64, false),
        ("open_date", DataType::Date32, false),
        ("size_tier", DataType::Utf8, false),
        ("is_head_office", DataType::Boolean, false),
    ]);
    if !include {
        return empty(schema);
    }
    let mut id = Int64Builder::new();
    let mut code = StringBuilder::new();
    let mut name = StringBuilder::new();
    let mut region = Int64Builder::new();
    let mut open = Date32Builder::new();
    let mut tier = StringBuilder::new();
    let mut hq = BooleanBuilder::new();
    for b in 0..=u.params.branches {
        id.append_value(i64::from(b));
        code.append_value(format!("BR{b:04}"));
        if b == 0 {
            name.append_value("Head Office");
        } else {
            name.append_value(format!("Branch {b:04}"));
        }
        region.append_value(u.region_of(b));
        open.append_value(range(
            h(u.params.seed, T_BRANCH, u64::from(b), 2, 0),
            i64::from(days_from_civil(1990, 1, 1)),
            i64::from(days_from_civil(2020, 12, 31)),
        ) as i32);
        let rel = u.rel_permille(b);
        tier.append_value(match (b, rel) {
            (0, _) => "HEAD_OFFICE",
            (_, 2_000..) => "LARGE",
            (_, 700..) => "MEDIUM",
            _ => "SMALL",
        });
        hq.append_value(b == 0);
    }
    let batch = finish(
        &schema,
        vec![
            Arc::new(id.finish()),
            Arc::new(code.finish()),
            Arc::new(name.finish()),
            Arc::new(region.finish()),
            Arc::new(open.finish()),
            Arc::new(tier.finish()),
            Arc::new(hq.finish()),
        ],
    )?;
    Ok(Built {
        schema,
        batches: vec![batch],
    })
}

/// Chart of accounts: ids 1..=80 balance sheet, 81..=200 profit and loss.
fn gl_account(include: bool) -> Result<Built, ArrowError> {
    let schema = schema(&[
        ("gl_account_id", DataType::Int64, false),
        ("account_code", DataType::Utf8, false),
        ("account_name", DataType::Utf8, false),
        ("pnl_category", DataType::Utf8, true),
        ("normal_side", DataType::Utf8, false),
        ("level", DataType::Int32, false),
        ("parent_id", DataType::Int64, true),
        ("is_leaf", DataType::Boolean, false),
    ]);
    if !include {
        return empty(schema);
    }
    let mut id = Int64Builder::new();
    let mut code = StringBuilder::new();
    let mut name = StringBuilder::new();
    let mut category = StringBuilder::new();
    let mut side = StringBuilder::new();
    let mut level = Int32Builder::new();
    let mut parent = Int64Builder::new();
    let mut leaf = BooleanBuilder::new();
    let bs_root = |g: i64| match g {
        1 => ("Assets", "D"),
        2 => ("Liabilities", "C"),
        _ => ("Equity", "C"),
    };
    for g in 1..=200i64 {
        id.append_value(g);
        code.append_value(format!("GL{g:04}"));
        match g {
            1..=3 => {
                let (label, normal) = bs_root(g);
                name.append_value(label);
                category.append_null();
                side.append_value(normal);
                level.append_value(1);
                parent.append_null();
                leaf.append_value(false);
            }
            4..=9 => {
                let root = (g - 4) / 2 + 1;
                let (label, normal) = bs_root(root);
                name.append_value(format!("{label} group {}", (g - 4) % 2 + 1));
                category.append_null();
                side.append_value(normal);
                level.append_value(2);
                parent.append_value(root);
                leaf.append_value(false);
            }
            10..=80 => {
                let root = match g {
                    10..=33 => 1,
                    34..=69 => 2,
                    _ => 3,
                };
                let (label, normal) = bs_root(root);
                let fixed = match g {
                    GL_INTEREST_RECEIVABLE => Some("Interest receivable"),
                    GL_CLEARING => Some("Settlement clearing"),
                    GL_LOAN_LOSS_ALLOWANCE => Some("Loan loss allowance"),
                    GL_INTEREST_PAYABLE => Some("Interest payable"),
                    GL_ACCRUED_EXPENSES => Some("Accrued expenses"),
                    _ => None,
                };
                match fixed {
                    Some(text) => name.append_value(text),
                    None => name.append_value(format!("{label} item {g:03}")),
                }
                category.append_null();
                side.append_value(normal);
                level.append_value(3);
                parent.append_value(4 + (root - 1) * 2 + g % 2);
                leaf.append_value(true);
            }
            81..=86 => {
                let (cat, normal) = PNL_CATEGORIES[(g - 81) as usize];
                name.append_value(cat_label(cat));
                category.append_value(cat);
                side.append_value(normal);
                level.append_value(1);
                parent.append_null();
                leaf.append_value(false);
            }
            87..=104 => {
                let c = ((g - 87) / 3) as usize;
                let (cat, normal) = PNL_CATEGORIES[c];
                name.append_value(format!("{} group {}", cat_label(cat), (g - 87) % 3 + 1));
                category.append_value(cat);
                side.append_value(normal);
                level.append_value(2);
                parent.append_value(81 + c as i64);
                leaf.append_value(false);
            }
            _ => {
                let c = ((g - 105) / i64::from(LEAVES_PER_CATEGORY)) as usize;
                let j = (g - 105) % i64::from(LEAVES_PER_CATEGORY);
                let (cat, normal) = PNL_CATEGORIES[c];
                name.append_value(format!("{} item {:02}", cat_label(cat), j + 1));
                category.append_value(cat);
                side.append_value(normal);
                level.append_value(3);
                parent.append_value(87 + c as i64 * 3 + j % 3);
                leaf.append_value(true);
            }
        }
    }
    let batch = finish(
        &schema,
        vec![
            Arc::new(id.finish()),
            Arc::new(code.finish()),
            Arc::new(name.finish()),
            Arc::new(category.finish()),
            Arc::new(side.finish()),
            Arc::new(level.finish()),
            Arc::new(parent.finish()),
            Arc::new(leaf.finish()),
        ],
    )?;
    Ok(Built {
        schema,
        batches: vec![batch],
    })
}

fn cat_label(cat: &str) -> &'static str {
    match cat {
        "INTEREST_INCOME" => "Interest income",
        "INTEREST_EXPENSE" => "Interest expense",
        "FEE_INCOME" => "Fee and commission income",
        "OPERATING_EXPENSE" => "Operating expense",
        "IMPAIRMENT_LOSS" => "Impairment loss",
        _ => "Other income",
    }
}

fn product(include: bool) -> Result<Built, ArrowError> {
    let schema = schema(&[
        ("product_id", DataType::Int64, false),
        ("product_code", DataType::Utf8, false),
        ("product_name", DataType::Utf8, false),
        ("product_line", DataType::Utf8, false),
        ("interest_bearing", DataType::Boolean, false),
        ("ftp_direction", DataType::Utf8, false),
    ]);
    if !include {
        return empty(schema);
    }
    let mut id = Int64Builder::new();
    let mut code = StringBuilder::new();
    let mut name = StringBuilder::new();
    let mut line_col = StringBuilder::new();
    let mut bearing = BooleanBuilder::new();
    let mut ftp = StringBuilder::new();
    for p in 1..=50i64 {
        let line = product_line(p);
        id.append_value(p);
        code.append_value(format!("P{p:03}"));
        let label = match line {
            Line::Deposit if p >= 26 => "Time deposit".to_owned(),
            Line::Deposit => "Demand deposit".to_owned(),
            other => other.code().to_ascii_lowercase().replace('_', " "),
        };
        name.append_value(format!("{label} {:02}", (p - 1) % 10 + 1));
        line_col.append_value(line.code());
        bearing.append_value(interest_bearing(p));
        ftp.append_value(line.ftp_direction());
    }
    let batch = finish(
        &schema,
        vec![
            Arc::new(id.finish()),
            Arc::new(code.finish()),
            Arc::new(name.finish()),
            Arc::new(line_col.finish()),
            Arc::new(bearing.finish()),
            Arc::new(ftp.finish()),
        ],
    )?;
    Ok(Built {
        schema,
        batches: vec![batch],
    })
}

fn cost_center(u: &Universe, include: bool) -> Result<Built, ArrowError> {
    const FUNCTIONS: [&str; 6] = [
        "TECHNOLOGY",
        "OPERATIONS",
        "RISK",
        "FINANCE",
        "HR",
        "MARKETING",
    ];
    let schema = schema(&[
        ("cost_center_id", DataType::Int64, false),
        ("cost_center_code", DataType::Utf8, false),
        ("cost_center_name", DataType::Utf8, false),
        ("function", DataType::Utf8, false),
    ]);
    if !include {
        return empty(schema);
    }
    let mut id = Int64Builder::new();
    let mut code = StringBuilder::new();
    let mut name = StringBuilder::new();
    let mut function = StringBuilder::new();
    for c in 1..=i64::from(u.params.cost_centers) {
        id.append_value(c);
        code.append_value(format!("CC{c:03}"));
        name.append_value(format!("Cost center {c:03}"));
        function.append_value(FUNCTIONS[(c as usize - 1) % FUNCTIONS.len()]);
    }
    let batch = finish(
        &schema,
        vec![
            Arc::new(id.finish()),
            Arc::new(code.finish()),
            Arc::new(name.finish()),
            Arc::new(function.finish()),
        ],
    )?;
    Ok(Built {
        schema,
        batches: vec![batch],
    })
}

/// Every head-office cost center allocates to every branch; weights sum to exactly 1.
fn allocation_rule(u: &Universe, include: bool) -> Result<Built, ArrowError> {
    let schema = schema(&[
        ("rule_id", DataType::Int64, false),
        ("cost_center_id", DataType::Int64, false),
        ("branch_id", DataType::Int64, false),
        ("weight", WEIGHT, false),
        ("effective_from", DataType::Date32, false),
    ]);
    if !include {
        return empty(schema);
    }
    let rows = (u.params.cost_centers * u.params.branches) as usize;
    let mut rule = Int64Builder::with_capacity(rows);
    let mut cc = Int64Builder::with_capacity(rows);
    let mut branch = Int64Builder::with_capacity(rows);
    let mut weight = dec(&WEIGHT, rows);
    let mut from = Date32Builder::with_capacity(rows);
    let mut rule_id = 0i64;
    for c in 1..=u.params.cost_centers {
        let raw: Vec<u64> = (1..=u.params.branches)
            .map(|b| {
                let noise = 800 + h(u.params.seed, T_ALLOC, u64::from(c), u64::from(b), 0) % 400;
                u.weight[b as usize] * noise / 1_000
            })
            .collect();
        let total: u64 = raw.iter().sum::<u64>().max(1);
        let mut micro: Vec<i128> = raw
            .iter()
            .map(|w| i128::from(*w) * 1_000_000 / i128::from(total))
            .collect();
        // Put the rounding remainder on the largest branch so weights sum to 1.000000.
        let remainder = 1_000_000 - micro.iter().sum::<i128>();
        micro[0] += remainder;
        for (b, w) in (1..=u.params.branches).zip(micro) {
            rule_id += 1;
            rule.append_value(rule_id);
            cc.append_value(i64::from(c));
            branch.append_value(i64::from(b));
            weight.append_value(w);
            from.append_value(days_from_civil(2025, 1, 1));
        }
    }
    let batch = finish(
        &schema,
        vec![
            Arc::new(rule.finish()),
            Arc::new(cc.finish()),
            Arc::new(branch.finish()),
            Arc::new(weight.finish()),
            Arc::new(from.finish()),
        ],
    )?;
    Ok(Built {
        schema,
        batches: vec![batch],
    })
}

/// Integer triangle wave in -1000..=1000 permille with the given period.
fn triangle_permille(day: u32, period: u32) -> i64 {
    let p = i64::from(period);
    let x = i64::from(day) % p;
    let half = p / 2;
    if x <= half {
        -1_000 + 2_000 * x / half.max(1)
    } else {
        1_000 - 2_000 * (x - half) / (p - half).max(1)
    }
}

fn fx_rate(u: &Universe, first: u32, last: u32) -> Result<Built, ArrowError> {
    let schema = schema(&[
        ("rate_date", DataType::Date32, false),
        ("currency", DataType::Utf8, false),
        ("rate_to_cny", RATE, false),
    ]);
    let mut date = Date32Builder::new();
    let mut ccy = StringBuilder::new();
    let mut rate = dec(&RATE, 0);
    for day in first..=last {
        for (c, code) in CURRENCIES.iter().enumerate() {
            date.append_value(bank_date(day));
            ccy.append_value(code);
            if c == 0 {
                rate.append_value(1_000_000);
            } else {
                // ±0.4% seasonal swing plus ±0.2% daily noise.
                let swing = triangle_permille(day + c as u32 * 5, 23) * 4;
                let noise = range(
                    h(u.params.seed, T_FX, u64::from(day), c as u64, 0),
                    -2_000,
                    2_000,
                );
                let base = FX_BASE_MICRO[c];
                rate.append_value(i128::from(base + base * (swing + noise) / 1_000_000));
            }
        }
    }
    let batch = finish(
        &schema,
        vec![
            Arc::new(date.finish()),
            Arc::new(ccy.finish()),
            Arc::new(rate.finish()),
        ],
    )?;
    Ok(Built {
        schema,
        batches: vec![batch],
    })
}

/// FTP curve by product, tenor bucket and date. `daily_rate = annual_rate / 360`, stored with
/// 12 decimals so products with balances stay exact in both engines.
fn ftp_rate(u: &Universe, first: u32, last: u32) -> Result<Built, ArrowError> {
    let schema = schema(&[
        ("rate_date", DataType::Date32, false),
        ("product_id", DataType::Int64, false),
        ("tenor_bucket", DataType::Int32, false),
        ("annual_rate", ANNUAL_RATE, false),
        ("daily_rate", DAILY_RATE, false),
    ]);
    let mut date = Date32Builder::new();
    let mut product = Int64Builder::new();
    let mut tenor = Int32Builder::new();
    let mut annual = dec(&ANNUAL_RATE, 0);
    let mut daily = dec(&DAILY_RATE, 0);
    for day in first..=last {
        for p in 1..=50i64 {
            for t in 1..=10i32 {
                let noise = range(
                    h(u.params.seed, T_FTP, u64::from(day), p as u64, t as u64),
                    -50,
                    50,
                );
                let line_spread = match product_line(p) {
                    Line::CorpLoan => 300,
                    Line::RetailLoan => 400,
                    Line::Deposit => 0,
                    Line::Wealth => 100,
                    Line::Card => 600,
                };
                // Annual rate in ppm: 1.50% + 0.20% per tenor bucket + product spread.
                let ppm = 15_000 + i64::from(t) * 2_000 + line_spread * 10 + noise;
                date.append_value(bank_date(day));
                product.append_value(p);
                tenor.append_value(t);
                annual.append_value(i128::from(ppm));
                // ppm has 6 decimals; daily_rate has 12: ppm * 10^6 / 360, rounded half up.
                daily.append_value((i128::from(ppm) * 1_000_000 + 180) / 360);
            }
        }
    }
    let batch = finish(
        &schema,
        vec![
            Arc::new(date.finish()),
            Arc::new(product.finish()),
            Arc::new(tenor.finish()),
            Arc::new(annual.finish()),
            Arc::new(daily.finish()),
        ],
    )?;
    Ok(Built {
        schema,
        batches: vec![batch],
    })
}

/// Monthly budget by branch × budgeted P&L leaf for months 1..=6 of 2026, in CNY, natural sign.
fn budget(u: &Universe, include: bool) -> Result<Built, ArrowError> {
    let schema = schema(&[
        ("branch_id", DataType::Int64, false),
        ("gl_account_id", DataType::Int64, false),
        ("budget_year", DataType::Int32, false),
        ("budget_month", DataType::Int32, false),
        ("amount", AMOUNT, false),
    ]);
    if !include {
        return empty(schema);
    }
    // Monthly CNY cents per budgeted leaf for an average-size branch.
    const CAT_BASE: [i64; 6] = [
        150_000_000,
        60_000_000,
        5_000_000,
        12_000_000,
        4_000_000,
        1_500_000,
    ];
    let mut branch = Int64Builder::new();
    let mut gl = Int64Builder::new();
    let mut year = Int32Builder::new();
    let mut month = Int32Builder::new();
    let mut amount = dec(&AMOUNT, 0);
    for b in 1..=u.params.branches {
        let rel = u.rel_permille(b);
        for (c, base) in CAT_BASE.iter().enumerate() {
            for j in 0..BUDGETED_LEAVES {
                let leaf = pnl_leaf(c, j);
                for m in 1..=BUDGET_MONTHS {
                    let factor = range(
                        h(u.params.seed, T_BUDGET, u64::from(b), leaf as u64, m as u64),
                        700,
                        1_300,
                    );
                    branch.append_value(i64::from(b));
                    gl.append_value(leaf);
                    year.append_value(BUDGET_YEAR);
                    month.append_value(m);
                    amount.append_value(i128::from(base * rel / 1_000 * factor / 1_000));
                }
            }
        }
    }
    let batch = finish(
        &schema,
        vec![
            Arc::new(branch.finish()),
            Arc::new(gl.finish()),
            Arc::new(year.finish()),
            Arc::new(month.finish()),
            Arc::new(amount.finish()),
        ],
    )?;
    Ok(Built {
        schema,
        batches: vec![batch],
    })
}

fn account(u: &Universe, include: bool) -> BankTableData<'_> {
    let schema = schema(&[
        ("account_id", DataType::Int64, false),
        ("branch_id", DataType::Int64, false),
        ("product_id", DataType::Int64, false),
        ("customer_tier", DataType::Utf8, false),
        ("open_date", DataType::Date32, false),
        ("status", DataType::Utf8, false),
        ("tenor_bucket", DataType::Int32, false),
        ("currency", DataType::Utf8, false),
    ]);
    let total = if include { u.accounts.len() } else { 0 };
    let batch_schema = schema.clone();
    let batches = (0..total).step_by(CHUNK_ROWS).map(move |chunk_start| {
        let chunk = &u.accounts[chunk_start..(chunk_start + CHUNK_ROWS).min(total)];
        let n = chunk.len();
        let mut id = Int64Builder::with_capacity(n);
        let mut branch = Int64Builder::with_capacity(n);
        let mut product = Int64Builder::with_capacity(n);
        let mut tier = StringBuilder::with_capacity(n, n * 8);
        let mut open = Date32Builder::with_capacity(n);
        let mut status = StringBuilder::with_capacity(n, n * 7);
        let mut tenor = Int32Builder::with_capacity(n);
        let mut ccy = StringBuilder::with_capacity(n, n * 3);
        for (offset, acct) in chunk.iter().enumerate() {
            id.append_value((chunk_start + offset) as i64 + 1);
            branch.append_value(i64::from(acct.branch));
            product.append_value(i64::from(acct.product));
            tier.append_value(TIERS[acct.tier as usize]);
            open.append_value(acct.open_date);
            status.append_value(STATUSES[acct.status as usize]);
            tenor.append_value(i32::from(acct.tenor));
            ccy.append_value(CURRENCIES[acct.currency as usize]);
        }
        finish(
            &batch_schema,
            vec![
                Arc::new(id.finish()),
                Arc::new(branch.finish()),
                Arc::new(product.finish()),
                Arc::new(tier.finish()),
                Arc::new(open.finish()),
                Arc::new(status.finish()),
                Arc::new(tenor.finish()),
                Arc::new(ccy.finish()),
            ],
        )
    });
    BankTableData {
        schema,
        batches: Box::new(batches),
    }
}

/// End-of-day balances for ACTIVE and DORMANT accounts (closed accounts have no balance).
fn account_balance(u: &Universe, first: u32, last: u32) -> BankTableData<'_> {
    let schema = schema(&[
        ("account_id", DataType::Int64, false),
        ("balance_date", DataType::Date32, false),
        ("currency", DataType::Utf8, false),
        ("balance", AMOUNT, false),
    ]);
    let total = u.accounts.len();
    let batch_schema = schema.clone();
    let batches = (first..=last).flat_map(move |day| {
        let batch_schema = batch_schema.clone();
        (0..total).step_by(CHUNK_ROWS).map(move |chunk_start| {
            let end = (chunk_start + CHUNK_ROWS).min(total);
            let n = end - chunk_start;
            let mut id = Int64Builder::with_capacity(n);
            let mut date = Date32Builder::with_capacity(n);
            let mut ccy = StringBuilder::with_capacity(n, n * 3);
            let mut balance = dec(&AMOUNT, n);
            for idx in chunk_start..end {
                let acct = &u.accounts[idx];
                if acct.status == STATUS_CLOSED {
                    continue;
                }
                id.append_value(idx as i64 + 1);
                date.append_value(bank_date(day));
                ccy.append_value(CURRENCIES[acct.currency as usize]);
                balance.append_value(i128::from(u.balance_cents(idx as u32, day)));
            }
            finish(
                &batch_schema,
                vec![
                    Arc::new(id.finish()),
                    Arc::new(date.finish()),
                    Arc::new(ccy.finish()),
                    Arc::new(balance.finish()),
                ],
            )
        })
    });
    BankTableData {
        schema,
        batches: Box::new(batches),
    }
}

/// P8 write-back target. Columns are nullable because both engines derive nullable types for
/// aggregate output and Iceberg/Spark reject writing nullable values into required columns.
pub(crate) fn pnl_daily_schema() -> SchemaRef {
    schema(&[
        ("as_of_date", DataType::Date32, true),
        ("branch_id", DataType::Int64, true),
        ("region_id", DataType::Int64, true),
        ("pnl_category", DataType::Utf8, true),
        ("amount_cny", DataType::Decimal128(20, 2), true),
        ("entry_count", DataType::Int64, true),
    ])
}

fn gl_entry_schema() -> SchemaRef {
    schema(&[
        ("entry_id", DataType::Int64, false),
        ("batch_id", DataType::Int64, false),
        ("posting_date", DataType::Date32, false),
        ("branch_id", DataType::Int64, false),
        ("gl_account_id", DataType::Int64, false),
        ("product_id", DataType::Int64, true),
        ("account_id", DataType::Int64, true),
        ("cost_center_id", DataType::Int64, true),
        ("currency", DataType::Utf8, false),
        ("debit_credit", DataType::Utf8, false),
        ("amount", AMOUNT, false),
    ])
}

#[derive(Clone, Copy)]
struct Posting {
    gl: i64,
    product: Option<i64>,
    account: Option<i64>,
    cost_center: Option<i64>,
    debit: bool,
    cents: i64,
}

struct EntryBuilders {
    schema: SchemaRef,
    entry: Int64Builder,
    batch: Int64Builder,
    date: Date32Builder,
    branch: Int64Builder,
    gl: Int64Builder,
    product: Int64Builder,
    account: Int64Builder,
    cost_center: Int64Builder,
    currency: StringBuilder,
    dc: StringBuilder,
    amount: Decimal128Builder,
    rows: usize,
}

impl EntryBuilders {
    fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            entry: Int64Builder::with_capacity(CHUNK_ROWS),
            batch: Int64Builder::with_capacity(CHUNK_ROWS),
            date: Date32Builder::with_capacity(CHUNK_ROWS),
            branch: Int64Builder::with_capacity(CHUNK_ROWS),
            gl: Int64Builder::with_capacity(CHUNK_ROWS),
            product: Int64Builder::with_capacity(CHUNK_ROWS),
            account: Int64Builder::with_capacity(CHUNK_ROWS),
            cost_center: Int64Builder::with_capacity(CHUNK_ROWS),
            currency: StringBuilder::with_capacity(CHUNK_ROWS, CHUNK_ROWS * 3),
            dc: StringBuilder::with_capacity(CHUNK_ROWS, CHUNK_ROWS),
            amount: dec(&AMOUNT, CHUNK_ROWS),
            rows: 0,
        }
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
        if self.rows == 0 {
            return Ok(None);
        }
        self.rows = 0;
        Ok(Some(finish(
            &self.schema,
            vec![
                Arc::new(self.entry.finish()),
                Arc::new(self.batch.finish()),
                Arc::new(self.date.finish()),
                Arc::new(self.branch.finish()),
                Arc::new(self.gl.finish()),
                Arc::new(self.product.finish()),
                Arc::new(self.account.finish()),
                Arc::new(self.cost_center.finish()),
                Arc::new(self.currency.finish()),
                Arc::new(self.dc.finish()),
                Arc::new(self.amount.finish()),
            ],
        )?))
    }
}

/// Per-day posting state: batch and entry numbering are derived from the day so that a
/// later appended day never collides with existing ids.
struct DayWriter<'a> {
    u: &'a Universe,
    day: u32,
    date: i32,
    next_batch: i64,
    next_entry: i64,
    out: &'a mut EntryBuilders,
    batches: &'a mut Vec<RecordBatch>,
}

impl DayWriter<'_> {
    /// Write one balanced batch: the given postings plus one offset line on `offset_gl`.
    /// A small, fixed fraction of batches is deliberately unbalanced (P7 target).
    fn batch(
        &mut self,
        branch: u32,
        currency: usize,
        postings: &[Posting],
        offset_gl: i64,
    ) -> Result<(), ArrowError> {
        if postings.is_empty() {
            return Ok(());
        }
        let batch_id = i64::from(self.day) * 1_000_000 + self.next_batch;
        self.next_batch += 1;
        let mut debit = 0i64;
        let mut credit = 0i64;
        for p in postings {
            if p.debit {
                debit += p.cents;
            } else {
                credit += p.cents;
            }
        }
        let offset_debit = credit >= debit;
        let mut offset_cents = (credit - debit).abs();
        let x = h(self.u.params.seed, T_UNBAL, batch_id as u64, 0, 0);
        if hit_ppm(x, self.u.params.unbalanced_batch_ppm) {
            offset_cents += 1 + (mix64(x) % 100_000) as i64;
        }
        let offset = Posting {
            gl: offset_gl,
            product: None,
            account: None,
            cost_center: None,
            debit: offset_debit,
            cents: offset_cents,
        };
        for p in postings.iter().chain(std::iter::once(&offset)) {
            let entry_id = i64::from(self.day) * 100_000_000 + self.next_entry;
            self.next_entry += 1;
            let o = &mut *self.out;
            o.entry.append_value(entry_id);
            o.batch.append_value(batch_id);
            o.date.append_value(self.date);
            o.branch.append_value(i64::from(branch));
            o.gl.append_value(p.gl);
            o.product.append_option(p.product);
            o.account.append_option(p.account);
            o.cost_center.append_option(p.cost_center);
            o.currency.append_value(CURRENCIES[currency]);
            o.dc.append_value(if p.debit { "D" } else { "C" });
            o.amount.append_value(i128::from(p.cents));
            o.rows += 1;
            if o.rows == CHUNK_ROWS
                && let Some(batch) = o.flush()?
            {
                self.batches.push(batch);
            }
        }
        Ok(())
    }
}

/// Ledger entries, generated one posting day at a time in `posting_date` order.
fn gl_entry(u: &Universe, first: u32, last: u32) -> BankTableData<'_> {
    let schema = gl_entry_schema();
    let day_schema = schema.clone();
    let batches = (first..=last).flat_map(move |day| {
        let generated = (|| {
            let mut out = EntryBuilders::new(day_schema.clone());
            let mut batches = Vec::new();
            let mut w = DayWriter {
                u,
                day,
                date: bank_date(day),
                next_batch: 0,
                next_entry: 0,
                out: &mut out,
                batches: &mut batches,
            };
            write_day(&mut w)?;
            if let Some(batch) = out.flush()? {
                batches.push(batch);
            }
            Ok::<_, ArrowError>(batches)
        })();
        match generated {
            Ok(batches) => batches.into_iter().map(Ok).collect::<Vec<_>>(),
            Err(err) => vec![Err(err)],
        }
    });
    BankTableData {
        schema,
        batches: Box::new(batches),
    }
}

fn write_day(w: &mut DayWriter<'_>) -> Result<(), ArrowError> {
    let u = w.u;
    let seed = u.params.seed;
    let day = w.day;
    let weekend = is_weekend(w.date);
    let mut postings: Vec<Posting> = Vec::new();

    // Head office: cost-center expenses on business days (allocated to branches in P10).
    if !weekend {
        postings.clear();
        for cc in 1..=u64::from(u.params.cost_centers) {
            let lines = 2 + h(seed, T_HQ, u64::from(day), cc, 0) % 5;
            for k in 0..lines {
                let x = h(seed, T_HQ, u64::from(day), cc, k + 1);
                postings.push(Posting {
                    gl: pnl_leaf(CAT_OPEX, (x % 16) as u32),
                    product: None,
                    account: None,
                    cost_center: Some(cc as i64),
                    debit: true,
                    cents: range(mix64(x), 1_000_000, 20_000_000),
                });
            }
        }
        w.batch(0, 0, &postings, GL_ACCRUED_EXPENSES)?;
    }

    for b in 1..=u.params.branches {
        let accounts = &u.by_branch[b as usize];
        let rel = u.rel_permille(b);
        let key = |tag: u64, k: u64| h(seed, tag, u64::from(day), u64::from(b), k);

        // 1. Interest accruals for active interest-bearing accounts, one batch per currency
        //    and side (income for loans, expense for time deposits).
        for (c, list) in accounts.accrual.iter().enumerate() {
            for loans in [true, false] {
                postings.clear();
                for &idx in list {
                    let acct = &u.accounts[idx as usize];
                    let product = i64::from(acct.product);
                    let is_loan =
                        matches!(product_line(product), Line::CorpLoan | Line::RetailLoan);
                    if is_loan != loans {
                        continue;
                    }
                    if hit_ppm(
                        h(seed, T_ACCRUAL, u64::from(idx), u64::from(day), 0),
                        u.params.missing_accrual_ppm,
                    ) {
                        continue;
                    }
                    let balance = u.balance_cents(idx, day);
                    let accrual = ((i128::from(balance) * i128::from(product_rate_ppm(product))
                        + 180_000_000)
                        / 360_000_000)
                        .max(1) as i64;
                    let (gl, debit) = if loans {
                        let j = if product <= 10 {
                            (product % 8) as u32
                        } else {
                            8 + (product % 8) as u32
                        };
                        (pnl_leaf(CAT_II, j), false)
                    } else {
                        (pnl_leaf(CAT_IE, (product % 16) as u32), true)
                    };
                    postings.push(Posting {
                        gl,
                        product: Some(product),
                        account: Some(i64::from(idx) + 1),
                        cost_center: None,
                        debit,
                        cents: accrual,
                    });
                }
                let offset = if loans {
                    GL_INTEREST_RECEIVABLE
                } else {
                    GL_INTEREST_PAYABLE
                };
                w.batch(b, c, &postings, offset)?;
            }
        }

        // 2. Fee and commission income: ~1.5% of active accounts on business days, 0.6% on
        //    weekends. A small fraction is wrongly posted to closed accounts (P11).
        let rate_ppm = if weekend { 6_000 } else { 15_000 };
        let expected = accounts.active.len() as u64 * rate_ppm;
        let fees =
            expected / 1_000_000 + u64::from(key(T_FEE, 0) % 1_000_000 < expected % 1_000_000);
        let mut by_ccy: [Vec<Posting>; 5] = Default::default();
        for k in 0..fees {
            let x = key(T_FEE, k + 1);
            if accounts.active.is_empty() {
                break;
            }
            let closed = !accounts.closed.is_empty()
                && hit_ppm(mix64(x ^ 1), u.params.closed_account_fee_ppm);
            let idx = if closed {
                accounts.closed[(mix64(x ^ 2) % accounts.closed.len() as u64) as usize]
            } else {
                accounts.active[(mix64(x ^ 3) % accounts.active.len() as u64) as usize]
            };
            let acct = &u.accounts[idx as usize];
            let product = i64::from(acct.product);
            let line = Line::ALL
                .iter()
                .position(|l| *l == product_line(product))
                .unwrap_or(0) as u32;
            let cny_cents = range(mix64(x ^ 4), 500, 50_000);
            let cents = (cny_cents * 1_000_000 / FX_BASE_MICRO[acct.currency as usize]).max(1);
            by_ccy[acct.currency as usize].push(Posting {
                gl: pnl_leaf(CAT_FEE, line * 3 + (mix64(x ^ 5) % 3) as u32),
                product: Some(product),
                account: Some(i64::from(idx) + 1),
                cost_center: None,
                debit: false,
                cents,
            });
        }
        for (c, list) in by_ccy.iter().enumerate() {
            w.batch(b, c, list, GL_CLEARING)?;
        }

        // 3. Branch operating expenses on business days; rarely one very large line.
        if !weekend {
            postings.clear();
            let lines = 4 + key(T_OPEX, 0) % 5;
            let large = hit_ppm(key(T_LARGE, 0), u.params.large_amount_ppm);
            for k in 0..lines {
                let x = key(T_OPEX, k + 1);
                let mut cents = range(x, 100_000, 5_000_000) * rel / 1_000;
                if large && k == 0 {
                    cents *= 100;
                }
                postings.push(Posting {
                    gl: pnl_leaf(CAT_OPEX, (mix64(x) % 16) as u32),
                    product: None,
                    account: None,
                    cost_center: None,
                    debit: true,
                    cents: cents.max(1),
                });
            }
            w.batch(b, 0, &postings, GL_ACCRUED_EXPENSES)?;
        }

        // 4. Impairment provisions on ~10% of business days.
        if !weekend && key(T_IMPAIR, 0) % 10 == 0 {
            postings.clear();
            let lines = 1 + key(T_IMPAIR, 1) % 3;
            for k in 0..lines {
                let x = key(T_IMPAIR, k + 2);
                postings.push(Posting {
                    gl: pnl_leaf(CAT_IMP, (mix64(x) % 16) as u32),
                    product: None,
                    account: None,
                    cost_center: None,
                    debit: true,
                    cents: (range(x, 1_000_000, 100_000_000) * rel / 1_000).max(1),
                });
            }
            w.batch(b, 0, &postings, GL_LOAN_LOSS_ALLOWANCE)?;
        }

        // 5. Other income on ~20% of days.
        if key(T_OTHER, 0) % 5 == 0 {
            postings.clear();
            let lines = 1 + key(T_OTHER, 1) % 2;
            for k in 0..lines {
                let x = key(T_OTHER, k + 2);
                postings.push(Posting {
                    gl: pnl_leaf(CAT_OTHER, (mix64(x) % 16) as u32),
                    product: None,
                    account: None,
                    cost_center: None,
                    debit: false,
                    cents: (range(x, 100_000, 10_000_000) * rel / 1_000).max(1),
                });
            }
            w.batch(b, 0, &postings, GL_CLEARING)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use arrow_array::{Array, Date32Array, Decimal128Array, Int64Array, StringArray};

    use super::*;

    fn col<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<T>())
            .expect("column of expected type")
    }

    fn days(g: &BankGenerator, table: &str, first: u32, last: u32) -> Vec<RecordBatch> {
        g.table_days(table, first, last)
            .and_then(BankTableData::collect)
            .expect("generate table")
    }

    fn rows(batches: &[RecordBatch]) -> usize {
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    #[test]
    fn calendar_constants() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2026, 1, 1), BANK_START_DATE);
        assert_eq!(bank_date(BANK_BASE_DAYS), days_from_civil(2026, 3, 31));
        assert_eq!(bank_date(BANK_INCREMENTAL_DAY), days_from_civil(2026, 4, 1));
        // 2026-01-03 is a Saturday, 2026-01-05 a Monday.
        assert!(is_weekend(days_from_civil(2026, 1, 3)));
        assert!(!is_weekend(days_from_civil(2026, 1, 5)));
    }

    #[test]
    fn batches_balance_except_injected_and_ids_are_unique() {
        let generator = BankGenerator::new(&BankParams::tiny(7));
        let entries = days(&generator, "gl_entry", 1, 4);
        let mut net: BTreeMap<i64, i128> = BTreeMap::new();
        let mut ids = BTreeSet::new();
        let mut last_date = i32::MIN;
        for batch in &entries {
            let entry = col::<Int64Array>(batch, "entry_id");
            let batch_id = col::<Int64Array>(batch, "batch_id");
            let date = col::<Date32Array>(batch, "posting_date");
            let dc = col::<StringArray>(batch, "debit_credit");
            let amount = col::<Decimal128Array>(batch, "amount");
            for i in 0..batch.num_rows() {
                assert!(ids.insert(entry.value(i)), "duplicate entry id");
                assert!(date.value(i) >= last_date, "entries must be sorted by date");
                last_date = date.value(i);
                assert!(amount.value(i) >= 0);
                let signed = if dc.value(i) == "D" {
                    amount.value(i)
                } else {
                    -amount.value(i)
                };
                *net.entry(batch_id.value(i)).or_default() += signed;
            }
        }
        let unbalanced = net.values().filter(|v| **v != 0).count();
        assert!(net.len() > 20, "expected many batches, got {}", net.len());
        assert!(unbalanced > 0, "tiny fixture injects unbalanced batches");
        assert!(unbalanced < net.len() / 2);
    }

    #[test]
    fn appended_day_matches_full_generation() {
        let generator = BankGenerator::new(&BankParams::tiny(11));
        for table in ["fx_rate", "ftp_rate", "gl_entry"] {
            let full = days(&generator, table, 1, 3);
            let head = days(&generator, table, 1, 2);
            let tail = days(&generator, table, 3, 3);
            assert_eq!(rows(&full), rows(&head) + rows(&tail), "{table}");
        }
        let tail = days(&generator, "account_balance", 3, 3);
        assert!(rows(&tail) > 0);
        for batch in &tail {
            let dates = col::<Date32Array>(batch, "balance_date");
            assert!(dates.iter().all(|d| d == Some(bank_date(3))));
        }
        // Static tables are not repeated when a day is appended.
        assert_eq!(rows(&days(&generator, "account", 3, 3)), 0);
    }

    #[test]
    fn allocation_weights_sum_to_one() {
        let generator = BankGenerator::new(&BankParams::tiny(3));
        let mut sums: BTreeMap<i64, i128> = BTreeMap::new();
        for batch in &days(&generator, "allocation_rule", 1, 1) {
            let cc = col::<Int64Array>(batch, "cost_center_id");
            let weight = col::<Decimal128Array>(batch, "weight");
            for i in 0..batch.num_rows() {
                *sums.entry(cc.value(i)).or_default() += weight.value(i);
            }
        }
        assert_eq!(sums.len(), 2);
        assert!(sums.values().all(|s| *s == 1_000_000));
    }

    #[test]
    fn closed_accounts_have_no_balance_rows() {
        let generator = BankGenerator::new(&BankParams::tiny(5));
        let mut closed = BTreeSet::new();
        for batch in &days(&generator, "account", 1, 2) {
            let id = col::<Int64Array>(batch, "account_id");
            let status = col::<StringArray>(batch, "status");
            for i in 0..batch.num_rows() {
                if status.value(i) == "CLOSED" {
                    closed.insert(id.value(i));
                }
            }
        }
        assert!(!closed.is_empty());
        let balances = days(&generator, "account_balance", 1, 2);
        assert!(rows(&balances) > 0);
        for batch in &balances {
            let id = col::<Int64Array>(batch, "account_id");
            assert_eq!(id.null_count(), 0);
            assert!((0..batch.num_rows()).all(|i| !closed.contains(&id.value(i))));
        }
    }
}
