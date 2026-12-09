//! Event model shared by every engine (see `bench/fraud/CONTRACT.md` §2).

use serde::{Deserialize, Serialize};

/// W1 card transaction (`txn` topic).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Txn {
    pub txn_id: i64,
    /// Event time, Unix epoch milliseconds (UTC).
    pub event_time: i64,
    pub account_id: i64,
    pub merchant_id: i64,
    pub category: String,
    /// Amount in cents (integer, never floating point).
    pub amount_cents: i64,
    pub city_id: i64,
    pub device_id: i64,
    pub channel: String,
}

/// W2 bank transfer (`transfer` topic).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transfer {
    pub transfer_id: i64,
    pub event_time: i64,
    pub from_account: i64,
    pub to_account: i64,
    pub from_bank: i64,
    pub to_bank: i64,
    pub amount_cents: i64,
    pub currency: String,
    pub payment_format: String,
}

/// W2 alert rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertRule {
    FanIn,
    FanOut,
    Structuring,
}

impl AlertRule {
    pub const ALL: [Self; 3] = [Self::FanIn, Self::FanOut, Self::Structuring];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FanIn => "fan_in",
            Self::FanOut => "fan_out",
            Self::Structuring => "structuring",
        }
    }
}

/// W2 alert (`alerts` topic). Key `(account_id, day, rule)` is produced exactly once.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Alert {
    pub account_id: i64,
    /// UTC day start, epoch milliseconds.
    pub day: i64,
    pub rule: AlertRule,
    pub trigger_event_time: i64,
    pub trigger_transfer_id: i64,
}

/// Decision outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Approve,
    Review,
    Decline,
}

impl Verdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Approve => "approve",
            Self::Review => "review",
            Self::Decline => "decline",
        }
    }
}

/// Decision record written to the `decisions` topic.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DecisionEvent {
    pub txn_id: i64,
    pub event_time: i64,
    pub account_id: i64,
    pub decision: Verdict,
    pub rules: Vec<String>,
    pub score: f64,
    pub decided_at: i64,
}

/// Ground-truth label kept outside the message queue (results file only).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    /// `txn_id` (W1) or `transfer_id` (W2).
    pub id: i64,
    pub is_fraud: bool,
    /// `none`, `burst`, `card_test`, `stolen`, `geo` (W1 synthetic), `fraud` (Sparkov),
    /// `fan_in`, `fan_out`, `structuring` (W2 synthetic), `laundering` (IBM AML).
    pub fraud_type: String,
    /// Injected scenario number (synthetic), 0 otherwise.
    pub scenario_id: i64,
    /// Position inside the scenario (0-based).
    pub step: i64,
    /// Original identifier in the source dataset (empty for synthetic).
    pub original_id: String,
}

impl Label {
    pub fn normal(id: i64) -> Self {
        Self {
            id,
            is_fraud: false,
            fraud_type: "none".into(),
            scenario_id: 0,
            step: 0,
            original_id: String::new(),
        }
    }
}

/// One event of either workload, with its offset from the run start.
#[derive(Clone, Debug, PartialEq)]
pub struct Scheduled<E> {
    /// Microseconds after the run start at which the event is due.
    pub offset_us: u64,
    pub event: E,
    pub label: Label,
}

/// Unix epoch milliseconds now.
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Unix epoch microseconds now.
pub fn now_us() -> i64 {
    chrono::Utc::now().timestamp_micros()
}
