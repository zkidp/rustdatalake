//! T46 retail ERP feasibility probe (`docs/tasks/T46-erp-probe.md`, design `docs/ERP.md` §3).
//!
//! Verifies, without fixing anything, whether RisingWave v3.1.2 writes updates and deletes to
//! Iceberg correctly (merge-on-read and copy-on-write), whether `rdl sql` reads them back
//! correctly, who can merge the delete files (plan A: MoR + `rdl compact`; plan B: CoW +
//! RisingWave's own Iceberg compaction), partition pruning, and `run_id` reruns.
//!
//! Run only on `rdl-dev2`, inside `/tmp/rdl-docker.lock`, from the repository root:
//!
//! ```sh
//! flock /tmp/rdl-docker.lock -c 'CARGO_PROFILE_DEV_DEBUG=0 cargo test -p rdl-cli \
//!   --test it_erp_probe -- --ignored --nocapture; \
//!   docker compose -p rdl-erp-probe down -v --remove-orphans'
//! ```
//!
//! The test removes its own containers and volumes at the end (also on failure); the
//! trailing `down` only catches a killed run. Raw results go to `RDL_IT_ERP_OUT`
//! (default `target/erp-probe/<unix time>/`): `summary.json`, every `rdl` / Spark / RisingWave
//! output and the compose logs.
//!
//! Environment:
//! - `RDL_IT_ERP_ROWS` (default 10 000 000): base rows (= keys)
//! - `RDL_IT_ERP_NOTE_LEN` (default 110): length of the random `note` column, sets row width
//! - `RDL_IT_ERP_SOAK_SECS` (default 600) and `RDL_IT_ERP_SOAK_RATE` (default 1000 events/s):
//!   step 3c, writing while compacting
//! - `RDL_IT_ERP_COMPACT_EVERY_SECS` (default 60): `rdl compact` cadence during step 3c
//! - `RDL_IT_ERP_WARM_RUNS` (default 5): warm runs per timed query
//! - `RDL_IT_ERP_MIN_FREE_GB` (default 25): stop when the disk has less free space (card rule)
//! - `RDL_IT_ERP_SMOKE=1`: small smoke run; continue past 3b without a >= 96 MiB file
//! - `RDL_IT_ERP_PRODUCE_RATE` (default 0 = unlimited): cap on events per second sent to Redpanda

use std::{
    collections::{BTreeMap, HashMap},
    env, fs,
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use futures::TryStreamExt;
use iceberg::{
    Catalog, NamespaceIdent, TableCreation, TableIdent,
    expr::Reference as ColumnRef,
    spec::{
        DataContentType, Datum, Literal, Manifest, ManifestList, NestedField, PrimitiveLiteral,
        PrimitiveType, Schema, Transform, Type, UnboundPartitionSpec,
    },
};
use rdl_common::{Config, VersionsLock};
use rdl_sql::arrow::array::{Array, Int64Array, StringArray};
use rskafka::{
    chrono::{DateTime, Utc},
    client::{
        ClientBuilder,
        partition::{Compression, PartitionClient, UnknownTopicHandling},
    },
    record::Record,
};
use serde_json::{Value, json};

const SYSTEM_SQL: &str = include_str!("../../../bench/erp/probe/00_system.sql");
const SOURCE_SQL: &str = include_str!("../../../bench/erp/probe/01_source.sql");
const VIEWS_SQL: &str = include_str!("../../../bench/erp/probe/02_views.sql");
const SINK_MOR_SQL: &str = include_str!("../../../bench/erp/probe/03_sink_mor.sql");
const SINK_COW_SQL: &str = include_str!("../../../bench/erp/probe/04_sink_cow.sql");
const SINK_PLAIN_SQL: &str = include_str!("../../../bench/erp/probe/05_sink_plain.sql");
const BATCH_SQL: &str = include_str!("../../../bench/erp/probe/06_batch_rerun.sql");
const PROBE_COMPOSE: &str = include_str!("../../../bench/erp/probe/compose.yaml");
const VERSIONS_LOCK: &str = include_str!("../../../versions.lock");

const PROJECT: &str = "rdl-erp-probe";
const TOPIC: &str = "erp.online_order_item";
const PARTITIONS: i32 = 8;
const NS: &str = "erp_probe";
const T_MOR: &str = "online_order_item_mor";
const T_COW: &str = "online_order_item_cow";
const T_PLAIN: &str = "online_order_item_plain";
const T_SUMMARY: &str = "daily_summary";
const T_BATCH_RUN: &str = "batch_run";
const SPARK_IMAGE: &str = "rdl-bench-spark:4.1.4-iceberg-1.12.0";
const BIG_FILE_BYTES: u64 = 96 * 1024 * 1024;
const DATES: [&str; 4] = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"];
const MODES: [&str; 3] = ["HOME", "EXPRESS", "PICKUP"];
const ALPHABET: &[u8; 62] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
const SEED: u64 = 0x5446_3436_4552_5031;
const ORDER_BASE: i64 = 1_000_000;
const LATE_ROWS: u32 = 20_000;

// ---------------------------------------------------------------------------------------------
// Calendar helpers (no chrono in this crate).
// ---------------------------------------------------------------------------------------------

/// Days since 1970-01-01 (proleptic Gregorian), H. Hinnant's algorithm.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// RFC 3339 UTC with milliseconds; `us` is a multiple of 1000.
fn ts_string(us: i64) -> String {
    let secs = us.div_euclid(1_000_000);
    let ms = us.rem_euclid(1_000_000) / 1000;
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    let sod = secs.rem_euclid(86_400);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{ms:03}Z",
        sod / 3600,
        (sod / 60) % 60,
        sod % 60
    )
}

// ---------------------------------------------------------------------------------------------
// Deterministic event generator and reference.
// ---------------------------------------------------------------------------------------------

fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn h(key: u32, salt: u64) -> u64 {
    mix(SEED ^ mix(u64::from(key) ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15)))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Insert,
    Update,
    Move,
    Cancel,
    Delete,
    Reinsert,
}

/// One change event. `date` is the delivery date index of the row after the event
/// (for a delete: the date of the row being deleted, never sent).
#[derive(Clone, Copy, Debug)]
struct Ev {
    seq: u32,
    kind: Kind,
    date: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cat {
    InsertOnly,
    Update,
    Multi,
    Move,
    Cancel,
    Delete,
    Reinsert,
}

impl Cat {
    fn label(self) -> &'static str {
        match self {
            Cat::InsertOnly => "insert_only",
            Cat::Update => "single_update",
            Cat::Multi => "update_3_times",
            Cat::Move => "move_partition",
            Cat::Cancel => "status_cancel",
            Cat::Delete => "physical_delete",
            Cat::Reinsert => "delete_then_reinsert",
        }
    }
}

/// Base change plan of one key, a pure function of the key.
struct Plan {
    cat: Cat,
    events: [Ev; 4],
    len: usize,
    /// Emission order (indices into `events`); differs from seq order for out-of-order keys.
    emit: [usize; 4],
    /// The last emitted event is sent a second time, byte for byte, after all other waves.
    dup: bool,
    out_of_order: bool,
}

fn plan(key: u32) -> Plan {
    let r = h(key, 1) % 10_000;
    let d0 = (h(key, 2) % 4) as u8;
    let ev = |seq, kind, date| Ev { seq, kind, date };
    let ins = ev(1, Kind::Insert, d0);
    let filler = ins;
    let (cat, events, len) = if r < 50 {
        (
            Cat::Multi,
            [
                ins,
                ev(2, Kind::Update, d0),
                ev(3, Kind::Update, d0),
                ev(4, Kind::Update, d0),
            ],
            4,
        )
    } else if r < 100 {
        let d1 = ((u64::from(d0) + 1 + h(key, 3) % 3) % 4) as u8;
        (Cat::Move, [ins, ev(2, Kind::Move, d1), filler, filler], 2)
    } else if r < 150 {
        (
            Cat::Cancel,
            [ins, ev(2, Kind::Cancel, d0), filler, filler],
            2,
        )
    } else if r < 1000 {
        (
            Cat::Update,
            [ins, ev(2, Kind::Update, d0), filler, filler],
            2,
        )
    } else if r < 1100 {
        if h(key, 4).is_multiple_of(10) {
            (
                Cat::Reinsert,
                [
                    ins,
                    ev(2, Kind::Delete, d0),
                    ev(3, Kind::Reinsert, (d0 + 2) % 4),
                    filler,
                ],
                3,
            )
        } else {
            (
                Cat::Delete,
                [ins, ev(2, Kind::Delete, d0), filler, filler],
                2,
            )
        }
    } else {
        (Cat::InsertOnly, [ins, filler, filler, filler], 1)
    };
    let mut emit = [0, 1, 2, 3];
    let out_of_order = len >= 2 && h(key, 5) % 100 < 15;
    if out_of_order {
        emit.swap(len - 2, len - 1);
    }
    Plan {
        cat,
        events,
        len,
        emit,
        dup: h(key, 6) % 1000 < 2,
        out_of_order,
    }
}

/// Column values of one row version (everything except the key and the note).
#[derive(Debug, PartialEq, Eq)]
struct RowVals {
    store_id: i64,
    sku_id: i64,
    date: u8,
    mode: &'static str,
    status: &'static str,
    ordered_milli: i64,
    picked_milli: i64,
    price_cents: i64,
    amount_cents: i64,
    order_ts_us: i64,
    seq: i64,
}

fn order_ts_base_us() -> i64 {
    days_from_civil(2026, 11, 28) * 86_400_000_000
}

fn row_for(key: u32, ev: Ev) -> RowVals {
    let k = h(key, 10);
    let v = h(key, 1000 + u64::from(ev.seq));
    let ordered = if v.is_multiple_of(4) {
        250 + ((v >> 4) % 4750) as i64
    } else {
        (1 + ((v >> 4) % 12) as i64) * 1000
    };
    let price = 50 + ((v >> 12) % 5000) as i64;
    let (status, picked) = match ev.kind {
        Kind::Update => (
            "PICKED",
            ordered
                - if (v >> 20).is_multiple_of(5) {
                    ordered.min(1000)
                } else {
                    0
                },
        ),
        Kind::Cancel => ("CANCELLED", 0),
        _ => ("OPEN", 0),
    };
    RowVals {
        store_id: 1 + (k % 113) as i64,
        sku_id: 100_000 + ((k >> 8) % 33_000) as i64,
        date: ev.date,
        mode: MODES[((k >> 24) % 3) as usize],
        status,
        ordered_milli: ordered,
        picked_milli: picked,
        price_cents: price,
        amount_cents: (ordered * price + 500) / 1000,
        order_ts_us: order_ts_base_us() + ((k >> 32) % (3 * 86_400_000)) as i64 * 1000,
        seq: i64::from(ev.seq),
    }
}

fn note_for(key: u32, seq: u32, len: usize) -> String {
    let mut state = h(key, 0xA11C_E000 + u64::from(seq));
    let mut x = 0u64;
    let mut out = String::with_capacity(len);
    for i in 0..len {
        if i % 10 == 0 {
            state = mix(state);
            x = state;
        }
        out.push(ALPHABET[(x % 62) as usize] as char);
        x /= 62;
    }
    out
}

fn key_ids(key: u32) -> (i64, i64) {
    (ORDER_BASE + i64::from(key / 4), i64::from(key % 4) + 1)
}

fn key_from_ids(order_id: i64, item_no: i64) -> Option<u32> {
    if order_id < ORDER_BASE || !(1..=4).contains(&item_no) {
        return None;
    }
    u32::try_from((order_id - ORDER_BASE) * 4 + item_no - 1).ok()
}

fn event_json(key: u32, ev: Ev, note_len: usize) -> String {
    let (order_id, item_no) = key_ids(key);
    if ev.kind == Kind::Delete {
        return format!(
            r#"{{"order_id":{order_id},"item_no":{item_no},"op":"D","change_seq":{}}}"#,
            ev.seq
        );
    }
    let op = if matches!(ev.kind, Kind::Insert | Kind::Reinsert) {
        "I"
    } else {
        "U"
    };
    let r = row_for(key, ev);
    format!(
        concat!(
            r#"{{"order_id":{},"item_no":{},"op":"{}","change_seq":{},"store_id":{},"#,
            r#""sku_id":{},"delivery_date":"{}","delivery_mode":"{}","status":"{}","#,
            r#""ordered_qty_milli":{},"picked_qty_milli":{},"unit_price_cents":{},"#,
            r#""amount_cents":{},"order_ts":"{}","note":"{}"}}"#
        ),
        order_id,
        item_no,
        op,
        ev.seq,
        r.store_id,
        r.sku_id,
        DATES[usize::from(r.date)],
        r.mode,
        r.status,
        r.ordered_milli,
        r.picked_milli,
        r.price_cents,
        r.amount_cents,
        ts_string(r.order_ts_us),
        note_for(key, ev.seq, note_len)
    )
}

/// Expected lake content: base plans, later changes (steps 3b, 3c) and late inserts (step 5).
struct Reference {
    n: u32,
    note_len: usize,
    overrides: HashMap<u32, Ev>,
    /// (first key, count, date index) of late-arriving insert batches.
    late: Vec<(u32, u32, u8)>,
}

impl Reference {
    fn key_space(&self) -> u32 {
        self.n + self.late.iter().map(|(_, c, _)| c).sum::<u32>()
    }

    fn current(&self, key: u32) -> Option<Ev> {
        if let Some(ev) = self.overrides.get(&key) {
            return Some(*ev);
        }
        if key < self.n {
            let p = plan(key);
            return Some(p.events[p.len - 1]);
        }
        self.late
            .iter()
            .find(|(start, count, _)| key >= *start && key < start + count)
            .map(|(_, _, date)| Ev {
                seq: 1,
                kind: Kind::Insert,
                date: *date,
            })
    }

    fn live(&self, key: u32) -> Option<Ev> {
        self.current(key).filter(|ev| ev.kind != Kind::Delete)
    }

    /// Category labels a key is reported under (main category first, then flags).
    fn labels(&self, key: u32) -> Vec<&'static str> {
        if key >= self.n {
            return vec!["late_insert"];
        }
        let p = plan(key);
        let mut out = vec![p.cat.label()];
        if p.dup {
            out.push("flag_duplicate_event");
        }
        if p.out_of_order {
            out.push("flag_out_of_order");
        }
        if let Some(ev) = self.overrides.get(&key) {
            out.push("flag_later_change");
            if ev.date != p.events[0].date {
                out.push("flag_moved_partition");
            }
        } else if p.events[p.len - 1].date != p.events[0].date {
            out.push("flag_moved_partition");
        }
        out
    }

    fn expected_totals(&self) -> Totals {
        let mut t = Totals::default();
        for key in 0..self.key_space() {
            if let Some(ev) = self.live(key) {
                let r = row_for(key, ev);
                t.rows += 1;
                t.seq_sum += r.seq;
                t.amount_cents += r.amount_cents;
                let d = usize::from(r.date);
                t.by_date[d].0 += 1;
                t.by_date[d].1 += r.amount_cents;
            }
        }
        t
    }

    /// Change one live key (step 3b/3c); returns the event to send.
    fn change(&mut self, key: u32, kind: Kind, salt: u64) -> Option<Ev> {
        let cur = self.current(key)?;
        let date = match kind {
            Kind::Move => ((u64::from(cur.date) + 1 + h(key, salt) % 3) % 4) as u8,
            Kind::Reinsert => (cur.date + 1) % 4,
            _ => cur.date,
        };
        let ev = Ev {
            seq: cur.seq + 1,
            kind,
            date,
        };
        self.overrides.insert(key, ev);
        Some(ev)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Totals {
    rows: i64,
    seq_sum: i64,
    amount_cents: i64,
    by_date: [(i64, i64); 4],
}

impl Totals {
    fn to_json(self) -> Value {
        json!({
            "rows": self.rows,
            "seq_sum": self.seq_sum,
            "amount_cents": self.amount_cents,
            "by_date": DATES.iter().zip(self.by_date).map(|(d, (n, a))| json!({"date": d, "rows": n, "amount_cents": a})).collect::<Vec<_>>(),
        })
    }
}

/// Counts of the hard cases in the base plan (card table).
fn case_counts(n: u32) -> BTreeMap<&'static str, u64> {
    let mut c = BTreeMap::new();
    let mut events = 0u64;
    for key in 0..n {
        let p = plan(key);
        *c.entry(p.cat.label()).or_insert(0) += 1;
        events += p.len as u64;
        if p.dup {
            *c.entry("flag_duplicate_event").or_insert(0) += 1;
            events += 1;
        }
        if p.out_of_order {
            *c.entry("flag_out_of_order").or_insert(0) += 1;
        }
        if p.events[p.len - 1].date != p.events[0].date {
            *c.entry("flag_moved_partition").or_insert(0) += 1;
        }
        if p.len > 1 {
            *c.entry("keys_changed_after_insert").or_insert(0) += 1;
        }
    }
    c.insert("events_total", events);
    c
}

// ---------------------------------------------------------------------------------------------
// Row-by-row comparison against the reference (streaming, O(keys) bytes of memory).
// ---------------------------------------------------------------------------------------------

#[derive(Debug)]
struct LakeRow<'a> {
    order_id: i64,
    item_no: i64,
    store_id: i64,
    sku_id: i64,
    date: &'a str,
    mode: &'a str,
    status: &'a str,
    ordered_milli: i64,
    picked_milli: i64,
    price_cents: i64,
    amount_cents: i64,
    order_ts_us: i64,
    note: &'a str,
    seq: i64,
}

#[derive(Default, Clone, Copy)]
struct LabelStat {
    expected: u64,
    missing: u64,
    duplicated: u64,
    mismatched: u64,
    extra: u64,
}

struct Checker<'r> {
    r: &'r Reference,
    seen: Vec<u8>,
    rows: u64,
    extra_rows: u64,
    mismatched_rows: u64,
    bad_rows: u64,
    examples: Vec<String>,
    labels: BTreeMap<&'static str, LabelStat>,
}

impl<'r> Checker<'r> {
    fn new(r: &'r Reference) -> Self {
        Self {
            r,
            seen: vec![0; r.key_space() as usize],
            rows: 0,
            extra_rows: 0,
            mismatched_rows: 0,
            bad_rows: 0,
            examples: Vec::new(),
            labels: BTreeMap::new(),
        }
    }

    fn example(&mut self, text: String) {
        if self.examples.len() < 20 {
            self.examples.push(text);
        }
    }

    fn bad(&mut self, text: String) {
        self.rows += 1;
        self.bad_rows += 1;
        self.example(text);
    }

    fn check(&mut self, row: &LakeRow<'_>) {
        self.rows += 1;
        let Some(key) =
            key_from_ids(row.order_id, row.item_no).filter(|k| (*k as usize) < self.seen.len())
        else {
            self.extra_rows += 1;
            self.labels.entry("unknown_key").or_default().extra += 1;
            self.example(format!("unknown key: {row:?}"));
            return;
        };
        let slot = &mut self.seen[key as usize];
        *slot = slot.saturating_add(1);
        let Some(ev) = self.r.live(key) else {
            self.extra_rows += 1;
            for label in self.r.labels(key) {
                self.labels.entry(label).or_default().extra += 1;
            }
            self.example(format!("row for deleted key: {row:?}"));
            return;
        };
        let e = row_for(key, ev);
        let note = note_for(key, ev.seq, self.r.note_len);
        let ok = row.store_id == e.store_id
            && row.sku_id == e.sku_id
            && row.date == DATES[usize::from(e.date)]
            && row.mode == e.mode
            && row.status == e.status
            && row.ordered_milli == e.ordered_milli
            && row.picked_milli == e.picked_milli
            && row.price_cents == e.price_cents
            && row.amount_cents == e.amount_cents
            && row.order_ts_us == e.order_ts_us
            && row.note == note
            && row.seq == e.seq;
        if !ok {
            self.mismatched_rows += 1;
            for label in self.r.labels(key) {
                self.labels.entry(label).or_default().mismatched += 1;
            }
            self.example(format!("mismatch: lake {row:?} expected {e:?}"));
        }
    }

    fn finish(mut self) -> CheckResult {
        let mut missing = 0u64;
        let mut dup_keys = 0u64;
        for key in 0..self.r.key_space() {
            if self.r.live(key).is_none() {
                continue;
            }
            let seen = self.seen[key as usize];
            let labels = self.r.labels(key);
            for label in &labels {
                let s = self.labels.entry(label).or_default();
                s.expected += 1;
                if seen == 0 {
                    s.missing += 1;
                }
                if seen > 1 {
                    s.duplicated += 1;
                }
            }
            if seen == 0 {
                missing += 1;
            }
            if seen > 1 {
                dup_keys += 1;
            }
        }
        let ok = missing == 0
            && dup_keys == 0
            && self.extra_rows == 0
            && self.mismatched_rows == 0
            && self.bad_rows == 0;
        let labels: BTreeMap<_, _> = self
            .labels
            .iter()
            .map(|(k, s)| {
                (
                    (*k).to_owned(),
                    json!({"expected_keys": s.expected, "missing": s.missing, "duplicated": s.duplicated, "mismatched": s.mismatched, "extra_rows": s.extra}),
                )
            })
            .collect();
        CheckResult {
            ok,
            json: json!({
                "match": ok,
                "rows_read": self.rows,
                "missing_keys": missing,
                "duplicate_keys": dup_keys,
                "extra_rows": self.extra_rows,
                "mismatched_rows": self.mismatched_rows,
                "unparsable_rows": self.bad_rows,
                "by_case": labels,
                "examples": self.examples,
            }),
        }
    }
}

struct CheckResult {
    ok: bool,
    json: Value,
}

/// The projection both readers use, so that values compare as integers and plain strings.
fn compare_projection(table: &str, spark: bool) -> String {
    let (date, ts) = if spark {
        (
            "CAST(delivery_date AS STRING)",
            "unix_micros(order_ts)".to_owned(),
        )
    } else {
        (
            "CAST(delivery_date AS VARCHAR)",
            "CAST(order_ts AS BIGINT)".to_owned(),
        )
    };
    let catalog = if spark { "lake." } else { "" };
    format!(
        "SELECT order_id, item_no, store_id, sku_id, {date} AS delivery_date, delivery_mode, status, \
         CAST(ordered_qty * 1000 AS BIGINT) AS ordered_qty_milli, \
         CAST(picked_qty * 1000 AS BIGINT) AS picked_qty_milli, \
         CAST(unit_price * 100 AS BIGINT) AS unit_price_cents, \
         CAST(amount * 100 AS BIGINT) AS amount_cents, \
         {ts} AS order_ts_us, note, change_seq \
         FROM {catalog}{NS}.{table}"
    )
}

fn parse_csv_row(line: &str) -> Result<LakeRow<'_>> {
    let f: Vec<&str> = line.split(',').collect();
    ensure!(f.len() == 14, "expected 14 fields, got {}", f.len());
    let int = |i: usize| -> Result<i64> {
        f[i].parse::<i64>()
            .with_context(|| format!("field {i} '{}'", f[i]))
    };
    Ok(LakeRow {
        order_id: int(0)?,
        item_no: int(1)?,
        store_id: int(2)?,
        sku_id: int(3)?,
        date: f[4],
        mode: f[5],
        status: f[6],
        ordered_milli: int(7)?,
        picked_milli: int(8)?,
        price_cents: int(9)?,
        amount_cents: int(10)?,
        order_ts_us: int(11)?,
        note: f[12],
        seq: int(13)?,
    })
}

// ---------------------------------------------------------------------------------------------
// Process helpers.
// ---------------------------------------------------------------------------------------------

fn env_u64(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

fn repo_root() -> Result<PathBuf> {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .context("resolve repository root")
}

const RDL_ENV_KEYS: [&str; 15] = [
    "RDL_ENV_FILE",
    "RUSTFS_ACCESS_KEY",
    "RUSTFS_SECRET_KEY",
    "RDL_S3_ENDPOINT",
    "RDL_LAKEKEEPER_URL",
    "RDL_WAREHOUSE_S3_ENDPOINT",
    "RDL_WAREHOUSE",
    "RDL_NAMESPACE",
    "RDL_RISINGWAVE_ADDR",
    "RDL_RISINGWAVE_ENABLE_COMPACTION",
    "RDL_COMPACTION_TARGET_FILE_SIZE",
    "RDL_COMPACTION_MIN_FILES",
    "RDL_COMPACTION_TABLE_PATTERN",
    "RDL_CATALOG_KIND",
    "RDL_COMPACTOR_BUILD",
];

/// Peak resident set (VmHWM, KiB) of a running process; Linux only.
fn vm_hwm_kib(pid: u32) -> Option<u64> {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
}

struct RunInfo {
    status: ExitStatus,
    wall_secs: f64,
    peak_rss_kib: Option<u64>,
    stderr: String,
}

/// Run a command, streaming stdout lines to `on_line`, sampling peak RSS every 20 ms.
fn run_streaming(mut cmd: Command, mut on_line: impl FnMut(&str)) -> Result<RunInfo> {
    let started = Instant::now();
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("spawn command")?;
    let pid = child.id();
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let stop = stop.clone();
        thread::spawn(move || {
            let mut peak = None;
            while !stop.load(Ordering::Relaxed) {
                if let Some(v) = vm_hwm_kib(pid) {
                    peak = Some(v);
                }
                thread::sleep(Duration::from_millis(20));
            }
            peak
        })
    };
    let mut stderr_pipe = child.stderr.take().context("stderr pipe")?;
    let stderr_reader = thread::spawn(move || {
        let mut s = String::new();
        let _ = stderr_pipe.read_to_string(&mut s);
        s
    });
    let stdout = child.stdout.take().context("stdout pipe")?;
    let mut reader = BufReader::with_capacity(1 << 20, stdout);
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        on_line(line.trim_end_matches(['\n', '\r']));
    }
    let status = child.wait()?;
    stop.store(true, Ordering::Relaxed);
    let peak_rss_kib = sampler.join().ok().flatten();
    let stderr = stderr_reader.join().unwrap_or_default();
    Ok(RunInfo {
        status,
        wall_secs: started.elapsed().as_secs_f64(),
        peak_rss_kib,
        stderr,
    })
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    if values.is_empty() {
        return f64::NAN;
    }
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        values[mid]
    } else {
        (values[mid - 1] + values[mid]) / 2.0
    }
}

fn extract_number(text: &str, marker: &str) -> Option<u64> {
    let start = text.find(marker)? + marker.len();
    let digits: String = text[start..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

fn scan_kind(explain: &str) -> &'static str {
    if explain.contains("ParallelIcebergScanExec") {
        "ParallelIcebergScanExec"
    } else if explain.contains("IcebergTableScan") {
        "IcebergTableScan (fallback)"
    } else {
        "unknown"
    }
}

// ---------------------------------------------------------------------------------------------
// Harness.
// ---------------------------------------------------------------------------------------------

struct Harness {
    repo: PathBuf,
    root: PathBuf,
    out: PathBuf,
    rw_image: String,
    rt: tokio::runtime::Runtime,
    summary: Value,
    secrets: Vec<String>,
    min_free_bytes: u64,
    warm_runs: usize,
}

struct Teardown {
    root: PathBuf,
    out: PathBuf,
    rw_image: String,
    rdl: PathBuf,
}

/// `docker compose` over the probe project: base + RisingWave + compaction + probe services.
fn compose_cmd(root: &Path, rw_image: &str) -> Command {
    let mut c = Command::new("docker");
    c.current_dir(root)
        .env("RISINGWAVE_IMAGE", rw_image)
        .args(["compose", "--project-directory"])
        .arg(root)
        .arg("--env-file")
        .arg(root.join("deploy/.env"))
        .args([
            "-f",
            "deploy/compose.yaml",
            "-f",
            "deploy/compose.risingwave.yaml",
            "-f",
            "deploy/compose.compaction.yaml",
            "-f",
            "deploy/compose.erp-probe.yaml",
            "--profile",
            "risingwave",
        ]);
    c
}

impl Teardown {
    fn compose(&self) -> Command {
        compose_cmd(&self.root, &self.rw_image)
    }
}

impl Drop for Teardown {
    fn drop(&mut self) {
        let logs = self.out.join("logs");
        let _ = fs::create_dir_all(&logs);
        for service in [
            "risingwave-meta",
            "risingwave-compute",
            "risingwave-compactor",
            "risingwave-iceberg-compactor",
            "risingwave-frontend",
            "lakekeeper",
            "rustfs",
            "redpanda",
        ] {
            if let Ok(out) = self
                .compose()
                .args([
                    "logs",
                    "--no-color",
                    "--timestamps",
                    "--tail",
                    "200000",
                    service,
                ])
                .output()
            {
                let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
                text.push_str(&String::from_utf8_lossy(&out.stderr));
                let _ = fs::write(logs.join(format!("{service}.log")), text);
            }
        }
        // RustFS writes its logs to /logs inside the container (RUSTFS_OBS_LOG_DIRECTORY).
        let _ = self
            .compose()
            .args(["cp", "rustfs:/logs"])
            .arg(logs.join("rustfs-files"))
            .status();
        let _ = self
            .compose()
            .args(["down", "-v", "--remove-orphans"])
            .status();
        let mut rdl = Command::new(&self.rdl);
        rdl.current_dir(&self.root)
            .arg("--project-dir")
            .arg(&self.root)
            .args(["down", "--volumes", "--yes"]);
        for key in RDL_ENV_KEYS {
            rdl.env_remove(key);
        }
        let _ = rdl.status();
        let _ = fs::remove_dir_all(self.out.join("spark"));
    }
}

impl Harness {
    fn new() -> Result<Self> {
        let repo = repo_root()?;
        let out = match env::var("RDL_IT_ERP_OUT") {
            Ok(p) if !p.trim().is_empty() => PathBuf::from(p),
            _ => repo.join("target/erp-probe").join(unix_secs().to_string()),
        };
        fs::create_dir_all(&out)?;
        let root = env::temp_dir().join(PROJECT);
        if root.exists() {
            fs::remove_dir_all(&root).ok();
        }
        fs::create_dir_all(root.join("deploy/sql/risingwave"))?;
        fs::copy(repo.join("versions.lock"), root.join("versions.lock"))?;
        for rel in [
            "deploy/compose.yaml",
            "deploy/compose.risingwave.yaml",
            "deploy/compose.compaction.yaml",
            "deploy/sql/risingwave/orders.sql",
        ] {
            fs::copy(repo.join(rel), root.join(rel))?;
        }
        fs::copy(
            repo.join("bench/erp/probe/compose.yaml"),
            root.join("deploy/compose.erp-probe.yaml"),
        )?;
        let lock = VersionsLock::read(&repo)?;
        let rw_image = lock.image("risingwave")?.to_owned();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()?;
        Ok(Self {
            repo,
            root,
            out,
            rw_image,
            rt,
            summary: json!({"started_unix": unix_secs()}),
            secrets: Vec::new(),
            min_free_bytes: env_u64("RDL_IT_ERP_MIN_FREE_GB", 25) * 1_000_000_000,
            warm_runs: env_u64("RDL_IT_ERP_WARM_RUNS", 5) as usize,
        })
    }

    fn redact(&self, text: &str) -> String {
        let mut t = text.to_owned();
        for s in &self.secrets {
            if !s.is_empty() {
                t = t.replace(s.as_str(), "<redacted>");
            }
        }
        t
    }

    fn save(&self, name: &str, text: &str) -> Result<()> {
        let path = self.out.join(name);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, self.redact(text))?;
        Ok(())
    }

    fn record(&mut self, path: &[&str], value: Value) -> Result<()> {
        let mut node = &mut self.summary;
        for (i, part) in path.iter().enumerate() {
            if !node.is_object() {
                *node = json!({});
            }
            let obj = node.as_object_mut().context("summary object")?;
            if i + 1 == path.len() {
                obj.insert((*part).to_owned(), value);
                break;
            }
            node = obj.entry((*part).to_owned()).or_insert_with(|| json!({}));
        }
        let text = serde_json::to_string_pretty(&self.summary)?;
        self.save("summary.json", &text)
    }

    fn log(&self, msg: &str) {
        let line = format!("[{}] {msg}", unix_secs());
        println!("{line}");
        let path = self.out.join("progress.log");
        let mut existing = fs::read_to_string(&path).unwrap_or_default();
        existing.push_str(&line);
        existing.push('\n');
        let _ = fs::write(path, existing);
    }

    /// Card stop rule: free disk below the limit (default 25 GB).
    /// Card stop rule while waiting: RisingWave state can grow by tens of GB between steps.
    fn disk_guard(&self) -> Result<()> {
        for path in [self.out.as_path(), Path::new("/var/lib/docker")] {
            let Ok(output) = Command::new("df")
                .args(["-B1", "--output=avail"])
                .arg(path)
                .output()
            else {
                continue;
            };
            let avail = String::from_utf8_lossy(&output.stdout)
                .lines()
                .nth(1)
                .and_then(|l| l.trim().parse::<u64>().ok());
            if let Some(avail) = avail
                && avail < self.min_free_bytes
            {
                bail!(
                    "STOP (card rule): free disk {:.1} GB < {:.0} GB on {} while waiting",
                    avail as f64 / 1e9,
                    self.min_free_bytes as f64 / 1e9,
                    path.display()
                );
            }
        }
        Ok(())
    }

    /// Checks the results disk and the disk holding Docker volumes (they may differ).
    fn check_disk(&mut self, step: &str) -> Result<()> {
        let mut disk = self
            .summary
            .get("disk_free_bytes")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let mut lowest: Option<(u64, String)> = None;
        for path in [self.out.clone(), PathBuf::from("/var/lib/docker")] {
            let Ok(output) = Command::new("df")
                .args(["-B1", "--output=avail"])
                .arg(&path)
                .output()
            else {
                continue;
            };
            let text = String::from_utf8_lossy(&output.stdout);
            let Some(avail) = text
                .lines()
                .nth(1)
                .and_then(|l| l.trim().parse::<u64>().ok())
            else {
                continue;
            };
            let label = path.display().to_string();
            disk[step][&label] = json!(avail);
            if lowest.as_ref().is_none_or(|(a, _)| avail < *a) {
                lowest = Some((avail, label));
            }
        }
        self.record(&["disk_free_bytes"], disk)?;
        if let Some((avail, label)) = lowest
            && avail < self.min_free_bytes
        {
            bail!(
                "STOP (card rule): free disk {:.1} GB < {:.0} GB on {label} at step {step}",
                avail as f64 / 1e9,
                self.min_free_bytes as f64 / 1e9
            );
        }
        Ok(())
    }

    fn rdl_cmd(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rdl"));
        command
            .current_dir(&self.root)
            .arg("--project-dir")
            .arg(&self.root)
            .args(args);
        for key in RDL_ENV_KEYS {
            command.env_remove(key);
        }
        command
    }

    fn rdl(&self, args: &[&str]) -> Result<String> {
        let output = self.rdl_cmd(args).output().context("execute rdl")?;
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        ensure!(
            output.status.success(),
            "rdl {args:?} failed ({}):\nstdout: {}\nstderr: {}",
            output.status,
            self.redact(&stdout),
            self.redact(&String::from_utf8_lossy(&output.stderr))
        );
        Ok(stdout)
    }

    /// `rdl sql --format csv`, returning data rows (header dropped) and run info.
    fn sql_csv(&self, sql: &str) -> Result<(Vec<String>, RunInfo)> {
        let mut rows = Vec::new();
        let mut header = true;
        let info = run_streaming(
            self.rdl_cmd(&["sql", "--timing", "--format", "csv", "-e", sql]),
            |line| {
                if header {
                    header = false;
                } else if !line.is_empty() {
                    rows.push(line.to_owned());
                }
            },
        )?;
        ensure!(
            info.status.success(),
            "rdl sql failed ({}): {sql}\n{}",
            info.status,
            self.redact(&info.stderr)
        );
        Ok((rows, info))
    }

    fn sql_text(&self, sql: &str) -> Result<String> {
        self.rdl(&["sql", "-e", sql])
    }

    fn compose(&self) -> Command {
        compose_cmd(&self.root, &self.rw_image)
    }

    fn config(&self) -> Result<Config> {
        Ok(Config::from_project(&self.root)?)
    }

    async fn rw(&self) -> Result<tokio_postgres::Client> {
        let (client, conn) = tokio_postgres::connect(
            "host=127.0.0.1 port=4566 user=root dbname=dev",
            tokio_postgres::NoTls,
        )
        .await
        .context("connect to RisingWave")?;
        tokio::spawn(conn);
        Ok(client)
    }

    fn rw_exec(&self, sql: &str) -> Result<()> {
        self.rt.block_on(async {
            let client = self.rw().await?;
            for stmt in split_sql(sql) {
                client
                    .batch_execute(&stmt)
                    .await
                    .with_context(|| format!("RisingWave: {stmt}"))?;
            }
            Ok(())
        })
    }

    fn rw_live_totals(&self) -> Result<(i64, i64)> {
        self.rt.block_on(async {
            let client = self.rw().await?;
            let row = client
                .query_one(
                    "SELECT count(*)::BIGINT, coalesce(sum(change_seq), 0)::BIGINT FROM erp_order_item_live",
                    &[],
                )
                .await?;
            Ok((row.get(0), row.get(1)))
        })
    }

    fn catalog(&self) -> Result<rdl_catalog::RestCatalog> {
        let config = self.config()?;
        self.rt
            .block_on(async { Ok(rdl_sql::connect_catalog(&config).await?) })
    }
}

/// Split a SQL file into statements: drop `--` comment lines, split on `;`.
fn split_sql(sql: &str) -> Vec<String> {
    let cleaned: String = sql
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    cleaned
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

/// A named section of 06_batch_rerun.sql with `{run_id}` / `{date}` filled in.
fn batch_sql(name: &str, run_id: i64, date: &str) -> Result<String> {
    let marker = format!("-- name: {name}");
    let start = BATCH_SQL
        .find(&marker)
        .with_context(|| format!("section {name}"))?;
    let rest = &BATCH_SQL[start + marker.len()..];
    let end = rest.find("-- name:").unwrap_or(rest.len());
    let body = split_sql(&rest[..end]);
    ensure!(body.len() == 1, "section {name} must hold one statement");
    Ok(body[0]
        .replace("{run_id}", &run_id.to_string())
        .replace("{date}", date))
}

// ---------------------------------------------------------------------------------------------
// Kafka producer.
// ---------------------------------------------------------------------------------------------

struct Producer {
    parts: Vec<PartitionClient>,
    bufs: Vec<Vec<Record>>,
    buffered: usize,
    sent: u64,
    bytes: u64,
    note_len: usize,
    /// Optional cap in events per second (`RDL_IT_ERP_PRODUCE_RATE`), measured from connect.
    rate: Option<u64>,
    started: Instant,
}

impl Producer {
    async fn connect(note_len: usize) -> Result<Self> {
        let client = ClientBuilder::new(vec!["127.0.0.1:19092".to_owned()])
            .client_id("rdl-erp-probe")
            .build()
            .await
            .context("connect to Redpanda")?;
        let controller = client.controller_client()?;
        match controller.create_topic(TOPIC, PARTITIONS, 1, 30_000).await {
            Ok(()) => {}
            Err(e) if e.to_string().contains("TopicAlreadyExists") => {}
            Err(e) => return Err(e).context("create topic"),
        }
        let mut parts = Vec::new();
        for p in 0..PARTITIONS {
            parts.push(
                client
                    .partition_client(TOPIC, p, UnknownTopicHandling::Retry)
                    .await?,
            );
        }
        Ok(Self {
            bufs: (0..PARTITIONS).map(|_| Vec::new()).collect(),
            rate: Some(env_u64("RDL_IT_ERP_PRODUCE_RATE", 0)).filter(|r| *r > 0),
            started: Instant::now(),
            parts,
            buffered: 0,
            sent: 0,
            bytes: 0,
            note_len,
        })
    }

    async fn push(&mut self, key: u32, ev: Ev) -> Result<()> {
        let (order_id, item_no) = key_ids(key);
        let value = event_json(key, ev, self.note_len).into_bytes();
        self.bytes += value.len() as u64;
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or_default();
        let record = Record {
            key: Some(format!("{order_id}:{item_no}").into_bytes()),
            value: Some(value),
            headers: BTreeMap::new(),
            timestamp: DateTime::<Utc>::from_timestamp_millis(millis).unwrap_or_default(),
        };
        let p = (h(key, 7) % PARTITIONS as u64) as usize;
        self.bufs[p].push(record);
        self.buffered += 1;
        if self.buffered >= 16_000 {
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        let mut pending = Vec::new();
        for (pc, buf) in self.parts.iter().zip(self.bufs.iter_mut()) {
            if !buf.is_empty() {
                let records = std::mem::take(buf);
                pending.push(pc.produce(records, Compression::Zstd));
            }
        }
        futures::future::try_join_all(pending)
            .await
            .context("produce to Redpanda")?;
        self.sent += self.buffered as u64;
        self.buffered = 0;
        if let Some(rate) = self.rate {
            let due = self.started + Duration::from_secs_f64(self.sent as f64 / rate as f64);
            tokio::time::sleep_until(tokio::time::Instant::from_std(due)).await;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// Iceberg helpers.
// ---------------------------------------------------------------------------------------------

fn ident(table: &str) -> Result<TableIdent> {
    Ok(TableIdent::from_strs([NS, table])?)
}

fn order_item_schema() -> Result<Schema> {
    let fields = vec![
        NestedField::optional(1, "order_id", Type::Primitive(PrimitiveType::Long)),
        NestedField::optional(2, "item_no", Type::Primitive(PrimitiveType::Int)),
        NestedField::optional(3, "store_id", Type::Primitive(PrimitiveType::Int)),
        NestedField::optional(4, "sku_id", Type::Primitive(PrimitiveType::Long)),
        NestedField::optional(5, "delivery_date", Type::Primitive(PrimitiveType::Date)),
        NestedField::optional(6, "delivery_mode", Type::Primitive(PrimitiveType::String)),
        NestedField::optional(7, "status", Type::Primitive(PrimitiveType::String)),
        NestedField::optional(8, "ordered_qty", Type::decimal(18, 3)?),
        NestedField::optional(9, "picked_qty", Type::decimal(18, 3)?),
        NestedField::optional(10, "unit_price", Type::decimal(18, 2)?),
        NestedField::optional(11, "amount", Type::decimal(18, 2)?),
        NestedField::optional(12, "order_ts", Type::Primitive(PrimitiveType::Timestamptz)),
        NestedField::optional(13, "note", Type::Primitive(PrimitiveType::String)),
        NestedField::optional(14, "change_seq", Type::Primitive(PrimitiveType::Long)),
    ];
    Ok(Schema::builder()
        .with_fields(fields.into_iter().map(Arc::new))
        .build()?)
}

async fn create_tables(catalog: &rdl_catalog::RestCatalog) -> Result<()> {
    let ns = NamespaceIdent::new(NS.to_owned());
    if !catalog.namespace_exists(&ns).await? {
        catalog.create_namespace(&ns, HashMap::new()).await?;
    }
    for table in [T_MOR, T_COW, T_PLAIN] {
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(5, "delivery_date", Transform::Identity)?
            .build();
        let creation = TableCreation::builder()
            .name(table.to_owned())
            .schema(order_item_schema()?)
            .partition_spec(spec)
            .properties([
                ("format-version".to_owned(), "2".to_owned()),
                ("write.format.default".to_owned(), "parquet".to_owned()),
            ])
            .build();
        catalog.create_table(&ns, creation).await?;
    }
    let summary = Schema::builder()
        .with_fields(
            vec![
                NestedField::optional(1, "run_id", Type::Primitive(PrimitiveType::Long)),
                NestedField::optional(2, "delivery_date", Type::Primitive(PrimitiveType::Date)),
                NestedField::optional(3, "row_count", Type::Primitive(PrimitiveType::Long)),
                NestedField::optional(4, "amount_sum", Type::decimal(18, 2)?),
            ]
            .into_iter()
            .map(Arc::new),
        )
        .build()?;
    let batch_run = Schema::builder()
        .with_fields(
            vec![
                NestedField::optional(1, "run_id", Type::Primitive(PrimitiveType::Long)),
                NestedField::optional(2, "business_date", Type::Primitive(PrimitiveType::Date)),
                NestedField::optional(3, "status", Type::Primitive(PrimitiveType::String)),
            ]
            .into_iter()
            .map(Arc::new),
        )
        .build()?;
    for (name, schema) in [(T_SUMMARY, summary), (T_BATCH_RUN, batch_run)] {
        let creation = TableCreation::builder()
            .name(name.to_owned())
            .schema(schema)
            .build();
        catalog.create_table(&ns, creation).await?;
    }
    Ok(())
}

#[derive(Default)]
struct ContentStat {
    files: u64,
    bytes: u64,
    records: u64,
}

impl ContentStat {
    fn add(&mut self, bytes: u64, records: u64) {
        self.files += 1;
        self.bytes += bytes;
        self.records += records;
    }
    fn to_json(&self) -> Value {
        json!({"files": self.files, "bytes": self.bytes, "records": self.records})
    }
}

/// Live files of one snapshot by content type, data bytes per partition, big data files.
async fn snapshot_file_stats(
    table: &iceberg::table::Table,
    snapshot: &iceberg::spec::SnapshotRef,
) -> Result<Value> {
    let meta = table.metadata();
    let io = table.file_io();
    let list_bytes = io.new_input(snapshot.manifest_list())?.read().await?;
    let list = ManifestList::parse_with_version(&list_bytes, meta.format_version())?;
    let (mut data, mut pos, mut eq) = (
        ContentStat::default(),
        ContentStat::default(),
        ContentStat::default(),
    );
    let mut big = ContentStat::default();
    let mut by_partition: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut largest = 0u64;
    for mf in list.entries() {
        let bytes = io.new_input(&mf.manifest_path)?.read().await?;
        let manifest = Manifest::parse_avro(&bytes)?;
        for entry in manifest.entries() {
            if !entry.is_alive() {
                continue;
            }
            let file = entry.data_file();
            let (size, records) = (file.file_size_in_bytes(), file.record_count());
            match file.content_type() {
                DataContentType::Data => {
                    data.add(size, records);
                    largest = largest.max(size);
                    if size >= BIG_FILE_BYTES {
                        big.add(size, records);
                    }
                    let part = partition_label(file.partition());
                    let slot = by_partition.entry(part).or_default();
                    slot.0 += 1;
                    slot.1 += size;
                }
                DataContentType::PositionDeletes => pos.add(size, records),
                DataContentType::EqualityDeletes => eq.add(size, records),
            }
        }
    }
    Ok(json!({
        "snapshot_id": snapshot.snapshot_id(),
        "sequence_number": snapshot.sequence_number(),
        "data": data.to_json(),
        "position_deletes": pos.to_json(),
        "equality_deletes": eq.to_json(),
        "data_files_ge_96mib": big.to_json(),
        "largest_data_file_bytes": largest,
        "data_by_partition": by_partition.iter().map(|(k, (f, b))| (k.clone(), json!({"files": f, "bytes": b}))).collect::<serde_json::Map<_, _>>(),
    }))
}

fn partition_label(partition: &iceberg::spec::Struct) -> String {
    match partition.fields().first() {
        Some(Some(Literal::Primitive(PrimitiveLiteral::Int(days)))) => {
            let (y, m, d) = civil_from_days(i64::from(*days));
            format!("{y:04}-{m:02}-{d:02}")
        }
        other => format!("{other:?}"),
    }
}

/// Planned scan tasks of the main branch: how many big data files have delete files attached.
async fn big_files_with_deletes(table: &iceberg::table::Table) -> Result<Value> {
    if table.metadata().current_snapshot().is_none() {
        return Ok(json!(null));
    }
    let tasks: Vec<_> = table
        .scan()
        .select_all()
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    let mut big = 0u64;
    let mut big_with_deletes = 0u64;
    let mut big_delete_refs = 0u64;
    let mut any_with_deletes = 0u64;
    for t in &tasks {
        let has = !t.deletes().is_empty();
        if has {
            any_with_deletes += 1;
        }
        if t.file_size_in_bytes() >= BIG_FILE_BYTES {
            big += 1;
            if has {
                big_with_deletes += 1;
                big_delete_refs += t.deletes().len() as u64;
            }
        }
    }
    Ok(json!({
        "scan_tasks": tasks.len(),
        "tasks_with_deletes": any_with_deletes,
        "big_data_files": big,
        "big_data_files_with_deletes": big_with_deletes,
        "delete_files_attached_to_big_files": big_delete_refs,
    }))
}

/// Files the iceberg-rust planner keeps for a delivery_date range (what IcebergTableScan reads).
async fn planned_files_for_dates(
    table: &iceberg::table::Table,
    first: usize,
    last: usize,
) -> Result<Value> {
    let lo = Datum::date(day_number(first));
    let hi = Datum::date(day_number(last));
    let predicate = ColumnRef::new("delivery_date")
        .greater_than_or_equal_to(lo)
        .and(ColumnRef::new("delivery_date").less_than_or_equal_to(hi));
    let tasks: Vec<_> = table
        .scan()
        .select_all()
        .with_filter(predicate)
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    let bytes: u64 = tasks.iter().map(|t| t.file_size_in_bytes()).sum();
    let mut delete_files: Vec<&str> = tasks
        .iter()
        .flat_map(|t| t.deletes().iter().map(|d| d.file_path.as_str()))
        .collect();
    delete_files.sort_unstable();
    delete_files.dedup();
    Ok(
        json!({"data_files": tasks.len(), "data_bytes": bytes, "distinct_delete_files": delete_files.len()}),
    )
}

fn day_number(idx: usize) -> i32 {
    (days_from_civil(2026, 12, 1) + idx as i64) as i32
}

// ---------------------------------------------------------------------------------------------
// Steps.
// ---------------------------------------------------------------------------------------------

impl Harness {
    fn table_stats(&self, table: &str) -> Result<Value> {
        let catalog = self.catalog()?;
        self.rt.block_on(async {
            let t = catalog.load_table(&ident(table)?).await?;
            let meta = t.metadata();
            let mut out = json!({
                "format_version": format!("{:?}", meta.format_version()),
                "snapshots": meta.snapshots().count(),
                "has_ingestion_branch": meta.snapshot_for_ref("ingestion").is_some(),
            });
            if let Some(s) = meta.current_snapshot() {
                out["main"] = snapshot_file_stats(&t, s).await?;
                out["main_scan"] = big_files_with_deletes(&t).await?;
            }
            if let Some(s) = meta.snapshot_for_ref("ingestion") {
                out["ingestion_branch"] = snapshot_file_stats(&t, s).await?;
            }
            Ok(out)
        })
    }

    fn lake_totals(&self, table: &str) -> Result<(i64, i64)> {
        let (rows, _) = self.sql_csv(&format!(
            "SELECT count(*) AS n, CAST(coalesce(sum(change_seq), 0) AS BIGINT) AS s FROM {NS}.{table}"
        ))?;
        let line = rows.first().context("no totals row")?;
        let mut f = line.split(',');
        let n = f.next().context("n")?.parse()?;
        let s = f.next().context("s")?.parse()?;
        Ok((n, s))
    }

    /// Poll until RisingWave's live view equals the reference.
    fn wait_rw(&self, expected: &Totals, timeout: Duration) -> Result<f64> {
        let started = Instant::now();
        loop {
            let (n, s) = self.rw_live_totals()?;
            if n == expected.rows && s == expected.seq_sum {
                return Ok(started.elapsed().as_secs_f64());
            }
            ensure!(
                started.elapsed() < timeout,
                "RisingWave live view did not catch up: ({n}, {s}) vs ({}, {})",
                expected.rows,
                expected.seq_sum
            );
            self.disk_guard()?;
            thread::sleep(Duration::from_secs(5));
        }
    }

    /// Poll the lake table (via `rdl sql`) until count and sum(change_seq) equal the reference.
    fn wait_lake(&self, table: &str, expected: &Totals, timeout: Duration) -> Result<Value> {
        let started = Instant::now();
        let mut polls = Vec::new();
        loop {
            let poll_started = started.elapsed().as_secs_f64();
            let got = self.lake_totals(table);
            let poll_end = started.elapsed().as_secs_f64();
            match got {
                Ok((n, s)) => {
                    polls.push(json!({"at_secs": poll_end, "rows": n, "seq_sum": s}));
                    if n == expected.rows && s == expected.seq_sum {
                        return Ok(json!({
                            "correct_after_secs": poll_end,
                            "last_poll_started_secs": poll_started,
                            "polls": polls,
                        }));
                    }
                }
                Err(e) => polls.push(json!({"at_secs": poll_end, "error": format!("{e:#}")})),
            }
            if started.elapsed() > timeout {
                return Ok(
                    json!({"correct_after_secs": null, "timeout_secs": timeout.as_secs(), "polls": polls}),
                );
            }
            self.disk_guard()?;
            thread::sleep(Duration::from_secs(10));
        }
    }

    /// Full row-by-row comparison through `rdl sql`.
    fn compare_rdl(&self, reference: &Reference, table: &str) -> Result<CheckResult> {
        let mut checker = Checker::new(reference);
        let mut header = true;
        let info = run_streaming(
            self.rdl_cmd(&[
                "sql",
                "--format",
                "csv",
                "-e",
                &compare_projection(table, false),
            ]),
            |line| {
                if header {
                    header = false;
                    return;
                }
                if line.is_empty() {
                    return;
                }
                match parse_csv_row(line) {
                    Ok(row) => checker.check(&row),
                    Err(e) => checker.bad(format!("{e:#}: {line}")),
                }
            },
        )?;
        ensure!(
            info.status.success(),
            "rdl sql full scan of {table} failed: {}",
            self.redact(&info.stderr)
        );
        let mut result = checker.finish();
        result.json["reader"] = json!("rdl sql");
        result.json["wall_secs"] = json!(info.wall_secs);
        result.json["peak_rss_kib"] = json!(info.peak_rss_kib);
        Ok(result)
    }

    /// Full row-by-row comparison through Spark (Stack J image, read-only check tool).
    fn compare_spark(&self, reference: &Reference, table: &str, tag: &str) -> Result<CheckResult> {
        let dir = self.out.join("spark");
        fs::create_dir_all(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o777))?;
        }
        let target = format!("{table}_{tag}");
        let sql = format!(
            "INSERT OVERWRITE DIRECTORY '/out/{target}' USING parquet {}",
            compare_projection(table, true)
        );
        let started = Instant::now();
        let output = Command::new("docker")
            .args(["run", "--rm", "--network", &format!("{PROJECT}_rdl")])
            .arg("-v")
            .arg(format!("{}:/out", dir.display()))
            .args(["--entrypoint", "/opt/spark/bin/spark-sql", SPARK_IMAGE])
            .args(["-S", "--master", "local[2]", "--driver-memory", "4g"])
            .args(spark_conf())
            .args(["-e", &sql])
            .output()
            .context("docker run spark-sql")?;
        let wall = started.elapsed().as_secs_f64();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        self.save(&format!("spark/{target}.stderr.txt"), &stderr)?;
        if !output.status.success() {
            bail!("Spark read of {table} failed:\n{}", self.redact(&stderr));
        }
        let mut checker = Checker::new(reference);
        let mut files = 0usize;
        let mut entries: Vec<_> = fs::read_dir(dir.join(&target))?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
            .collect();
        entries.sort();
        for path in entries {
            files += 1;
            let file = fs::File::open(&path)?;
            let reader =
                rdl_sql::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                    file,
                )?
                .with_batch_size(65_536)
                .build()?;
            for batch in reader {
                check_batch(&mut checker, &batch?)?;
            }
        }
        // Spark writes as its own user; remove the dump with the same image as root.
        let _ = Command::new("docker")
            .args(["run", "--rm", "--user", "0"])
            .arg("-v")
            .arg(format!("{}:/out", dir.display()))
            .args(["--entrypoint", "rm", SPARK_IMAGE, "-rf"])
            .arg(format!("/out/{target}"))
            .status();
        let mut result = checker.finish();
        result.json["reader"] = json!("spark 4.1.4 + iceberg 1.12.0");
        result.json["wall_secs"] = json!(wall);
        result.json["parquet_files"] = json!(files);
        Ok(result)
    }

    fn timed_queries(&self, reference: &Reference, table: &str, label: &str) -> Result<Value> {
        let expected = reference.expected_totals();
        let queries = [
            (
                "total",
                format!(
                    "SELECT count(*) AS n, CAST(sum(amount) * 100 AS BIGINT) AS amount_cents, \
                     CAST(sum(change_seq) AS BIGINT) AS seq_sum FROM {NS}.{table}"
                ),
            ),
            (
                "by_date",
                format!(
                    "SELECT CAST(delivery_date AS VARCHAR) AS d, count(*) AS n, \
                     CAST(sum(amount) * 100 AS BIGINT) AS amount_cents FROM {NS}.{table} \
                     GROUP BY delivery_date ORDER BY d"
                ),
            ),
        ];
        let mut out = json!({});
        for (name, sql) in &queries {
            let mut runs = Vec::new();
            let mut correct = true;
            let mut first_rows = Vec::new();
            for i in 0..=self.warm_runs {
                let (rows, info) = self.sql_csv(sql)?;
                let ok = match *name {
                    "total" => {
                        rows == vec![format!(
                            "{},{},{}",
                            expected.rows, expected.amount_cents, expected.seq_sum
                        )]
                    }
                    _ => {
                        let want: Vec<String> = DATES
                            .iter()
                            .zip(expected.by_date)
                            .filter(|(_, (n, _))| *n > 0)
                            .map(|(d, (n, a))| format!("{d},{n},{a}"))
                            .collect();
                        rows == want
                    }
                };
                correct &= ok;
                if i == 0 {
                    first_rows = rows.clone();
                }
                runs.push(json!({
                    "run": if i == 0 { "cold".to_owned() } else { format!("warm{i}") },
                    "wall_secs": info.wall_secs,
                    "peak_rss_kib": info.peak_rss_kib,
                    "timing": info.stderr.trim(),
                    "correct": ok,
                }));
            }
            let mut warm: Vec<f64> = runs
                .iter()
                .skip(1)
                .filter_map(|r| r["wall_secs"].as_f64())
                .collect();
            let peak = runs.iter().filter_map(|r| r["peak_rss_kib"].as_u64()).max();
            out[*name] = json!({
                "sql": sql,
                "cold_secs": runs[0]["wall_secs"],
                "warm_median_secs": median(&mut warm),
                "peak_rss_kib_max": peak,
                "all_correct": correct,
                "first_result": first_rows,
                "runs": runs,
            });
        }
        let explain = self.sql_text(&format!("EXPLAIN SELECT count(*) FROM {NS}.{table}"))?;
        self.save(&format!("explain/{label}_{table}_count.txt"), &explain)?;
        out["scan_kind"] = json!(scan_kind(&explain));
        Ok(out)
    }

    fn pruning(&self, table: &str) -> Result<Value> {
        let catalog = self.catalog()?;
        let t = self.rt.block_on(async {
            Ok::<_, anyhow::Error>(catalog.load_table(&ident(table)?).await?)
        })?;
        let mut out = json!({});
        for (name, first, last) in [("one_day", 1usize, 1usize), ("four_days", 0, 3)] {
            let pred = if first == last {
                format!("delivery_date = DATE '{}'", DATES[first])
            } else {
                format!(
                    "delivery_date BETWEEN DATE '{}' AND DATE '{}'",
                    DATES[first], DATES[last]
                )
            };
            let sql = format!(
                "SELECT count(*) AS n, CAST(sum(amount) * 100 AS BIGINT) AS amount_cents FROM {NS}.{table} WHERE {pred}"
            );
            let explain = self.sql_text(&format!("EXPLAIN {sql}"))?;
            self.save(&format!("explain/pruning_{table}_{name}.txt"), &explain)?;
            let analyze = self.sql_text(&format!("EXPLAIN ANALYZE {sql}"))?;
            self.save(
                &format!("explain/pruning_{table}_{name}_analyze.txt"),
                &analyze,
            )?;
            let mut walls = Vec::new();
            let mut result = Vec::new();
            for _ in 0..3 {
                let (rows, info) = self.sql_csv(&sql)?;
                walls.push(info.wall_secs);
                result = rows;
            }
            let planned = self.rt.block_on(planned_files_for_dates(&t, first, last))?;
            out[name] = json!({
                "sql": sql,
                "scan_kind": scan_kind(&explain),
                "explain_files": extract_number(&explain, "files="),
                "explain_row_groups": extract_number(&explain, "row_groups="),
                "iceberg_planner_with_predicate": planned,
                "wall_secs_median_of_3": median(&mut walls),
                "result": result,
            });
        }
        Ok(out)
    }

    fn rdl_compact(&self, table: &str, tag: &str) -> Result<Value> {
        let started = Instant::now();
        let output = self
            .rdl_cmd(&[
                "compact",
                &format!("{NS}.{table}"),
                "--target-file-size",
                "128MB",
            ])
            .output()
            .context("rdl compact")?;
        let wall = started.elapsed().as_secs_f64();
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        self.save(
            &format!("compact/{tag}.txt"),
            &format!(
                "exit: {}\n--- stdout\n{stdout}\n--- stderr\n{stderr}",
                output.status
            ),
        )?;
        let text = format!("{stdout}\n{stderr}");
        let lower = text.to_lowercase();
        Ok(json!({
            "exit_ok": output.status.success(),
            "wall_secs": wall,
            "skipped": lower.contains("skip"),
            "conflict_mentions": lower.matches("conflict").count(),
            "retry_mentions": lower.matches("retry").count() + lower.matches("retries").count(),
            "output_tail": self.redact(&text.lines().rev().take(12).collect::<Vec<_>>().into_iter().rev().collect::<Vec<_>>().join("\n")),
        }))
    }

    fn rw_log_counts(&self, since_unix: u64, tag: &str) -> Result<Value> {
        let mut out = json!({});
        for service in [
            "risingwave-compute",
            "risingwave-meta",
            "risingwave-iceberg-compactor",
        ] {
            let output = self
                .compose()
                .args([
                    "logs",
                    "--no-color",
                    "--since",
                    &since_unix.to_string(),
                    service,
                ])
                .output()?;
            let text = String::from_utf8_lossy(&output.stdout).into_owned();
            self.save(&format!("logs/{tag}_{service}.log"), &text)?;
            let lines: Vec<&str> = text.lines().collect();
            let count = |pred: &dyn Fn(&str) -> bool| {
                lines.iter().filter(|l| pred(&l.to_lowercase())).count()
            };
            out[service] = json!({
                "lines": lines.len(),
                "error_lines": count(&|l| l.contains("error")),
                "commit_failure_lines": count(&|l| l.contains("commit") && (l.contains("fail") || l.contains("error"))),
                "conflict_lines": count(&|l| l.contains("conflict") || l.contains("commitfailed") || l.contains("requirement failed") || l.contains("409")),
                "retry_lines": count(&|l| l.contains("retry")),
                "iceberg_compaction_lines": count(&|l| l.contains("iceberg") && l.contains("compact")),
            });
        }
        Ok(out)
    }
}

fn spark_conf() -> Vec<String> {
    [
        "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lake.type=rest",
        "spark.sql.catalog.lake.uri=http://lakekeeper:8181/catalog",
        "spark.sql.catalog.lake.warehouse=lake",
        "spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.lake.header.X-Iceberg-Access-Delegation=vended-credentials",
        "spark.sql.catalog.lake.s3.endpoint=http://rustfs:9000",
        "spark.sql.catalog.lake.s3.path-style-access=true",
        "spark.sql.catalog.lake.client.region=us-east-1",
        "spark.sql.session.timeZone=UTC",
        "spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS",
        "spark.ui.enabled=false",
    ]
    .iter()
    .flat_map(|c| ["--conf".to_owned(), (*c).to_owned()])
    .collect()
}

fn check_batch(
    checker: &mut Checker<'_>,
    batch: &rdl_sql::arrow::record_batch::RecordBatch,
) -> Result<()> {
    let col = |name: &str| {
        batch
            .column_by_name(name)
            .with_context(|| format!("column {name}"))
    };
    let i64s = |name: &str| -> Result<Int64Array> {
        let c = col(name)?;
        let casted = rdl_sql::arrow::compute::cast(c, &rdl_sql::arrow::datatypes::DataType::Int64)?;
        Ok(casted
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("int64")?
            .clone())
    };
    let strs = |name: &str| -> Result<StringArray> {
        let c = col(name)?;
        let casted = rdl_sql::arrow::compute::cast(c, &rdl_sql::arrow::datatypes::DataType::Utf8)?;
        Ok(casted
            .as_any()
            .downcast_ref::<StringArray>()
            .context("utf8")?
            .clone())
    };
    let order_id = i64s("order_id")?;
    let item_no = i64s("item_no")?;
    let store_id = i64s("store_id")?;
    let sku_id = i64s("sku_id")?;
    let date = strs("delivery_date")?;
    let mode = strs("delivery_mode")?;
    let status = strs("status")?;
    let ordered = i64s("ordered_qty_milli")?;
    let picked = i64s("picked_qty_milli")?;
    let price = i64s("unit_price_cents")?;
    let amount = i64s("amount_cents")?;
    let ts = i64s("order_ts_us")?;
    let note = strs("note")?;
    let seq = i64s("change_seq")?;
    for i in 0..batch.num_rows() {
        let nulls = [
            order_id.is_null(i),
            item_no.is_null(i),
            store_id.is_null(i),
            sku_id.is_null(i),
            date.is_null(i),
            mode.is_null(i),
            status.is_null(i),
            ordered.is_null(i),
            picked.is_null(i),
            price.is_null(i),
            amount.is_null(i),
            ts.is_null(i),
            note.is_null(i),
            seq.is_null(i),
        ];
        if nulls.iter().any(|n| *n) {
            checker.bad(format!(
                "null column in row: order_id={:?} item_no={:?}",
                (!order_id.is_null(i)).then(|| order_id.value(i)),
                (!item_no.is_null(i)).then(|| item_no.value(i))
            ));
            continue;
        }
        checker.check(&LakeRow {
            order_id: order_id.value(i),
            item_no: item_no.value(i),
            store_id: store_id.value(i),
            sku_id: sku_id.value(i),
            date: date.value(i),
            mode: mode.value(i),
            status: status.value(i),
            ordered_milli: ordered.value(i),
            picked_milli: picked.value(i),
            price_cents: price.value(i),
            amount_cents: amount.value(i),
            order_ts_us: ts.value(i),
            note: note.value(i),
            seq: seq.value(i),
        });
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Unit tests (no Docker).
// ---------------------------------------------------------------------------------------------

#[test]
fn erp_probe_calendar_helpers() {
    assert_eq!(days_from_civil(1970, 1, 1), 0);
    assert_eq!(days_from_civil(2000, 3, 1), 11_017);
    assert_eq!(civil_from_days(days_from_civil(2026, 12, 4)), (2026, 12, 4));
    assert_eq!(
        ts_string(days_from_civil(2026, 11, 28) * 86_400_000_000 + 3_723_456_000),
        "2026-11-28T01:02:03.456Z"
    );
    assert_eq!(day_number(0), days_from_civil(2026, 12, 1) as i32);
}

#[test]
fn erp_probe_generator_meets_case_minimums() {
    // The card's minimum counts hold for the default 10 M keys.
    let counts = case_counts(10_000_000);
    let get = |k: &str| counts.get(k).copied().unwrap_or(0);
    assert!(get("update_3_times") >= 10_000, "{counts:?}");
    assert!(get("move_partition") >= 10_000, "{counts:?}");
    assert!(get("status_cancel") >= 10_000, "{counts:?}");
    assert!(get("delete_then_reinsert") >= 1_000, "{counts:?}");
    assert!(get("flag_duplicate_event") >= 10_000, "{counts:?}");
    assert!(get("flag_out_of_order") >= 10_000, "{counts:?}");
    let changed = get("keys_changed_after_insert") as f64 / 1e7;
    assert!((0.105..0.115).contains(&changed), "{counts:?}");
    let deleted = (get("physical_delete") + get("delete_then_reinsert")) as f64 / 1e7;
    assert!((0.009..0.011).contains(&deleted), "{counts:?}");
    // Keys round-trip and the reference agrees with the plan.
    for key in [0u32, 3, 4, 9_999_999] {
        let (o, i) = key_ids(key);
        assert_eq!(key_from_ids(o, i), Some(key));
    }
    let r = Reference {
        n: 1000,
        note_len: 110,
        overrides: HashMap::new(),
        late: Vec::new(),
    };
    for key in 0..1000 {
        let p = plan(key);
        let last = p.events[p.len - 1];
        assert_eq!(r.live(key).is_some(), last.kind != Kind::Delete);
        assert!(p.events[..p.len].windows(2).all(|w| w[0].seq < w[1].seq));
        assert_eq!(note_for(key, 1, 110).len(), 110);
    }
    let json = event_json(
        5,
        Ev {
            seq: 1,
            kind: Kind::Insert,
            date: 2,
        },
        16,
    );
    assert!(json.contains(r#""delivery_date":"2026-12-03""#), "{json}");
    let del = event_json(
        5,
        Ev {
            seq: 2,
            kind: Kind::Delete,
            date: 2,
        },
        16,
    );
    assert!(!del.contains("delivery_date"), "{del}");
}

#[test]
fn erp_probe_assets_match_requirements() -> Result<()> {
    let lock = VersionsLock::parse(VERSIONS_LOCK)?;
    ensure!(
        PROBE_COMPOSE.contains(lock.image("risingwave")?),
        "probe compose must pin the RisingWave digest"
    );
    ensure!(
        PROBE_COMPOSE.contains(lock.image("fraud_redpanda")?),
        "probe compose must pin the Redpanda digest"
    );
    ensure!(PROBE_COMPOSE.contains("RW_COMPACTOR_MODE: dedicated_iceberg"));
    ensure!(PROBE_COMPOSE.contains("delete_objects_attempt_timeout_ms = 60000"));
    ensure!(
        PROBE_COMPOSE.contains("soft: 65536"),
        "RustFS needs a raised RLIMIT_NOFILE at 10 M rows (T46)"
    );
    for line in PROBE_COMPOSE.lines() {
        let t = line.trim();
        if let Some(port) = t.strip_prefix("- \"")
            && port.chars().next().is_some_and(|c| c.is_ascii_digit())
            && port.contains(':')
        {
            ensure!(
                port.starts_with("127.0.0.1:"),
                "host port must bind to 127.0.0.1: {t}"
            );
        }
    }
    ensure!(SYSTEM_SQL.contains("time_travel_retention_ms = 0"));
    ensure!(SOURCE_SQL.contains("topic = 'erp.online_order_item'"));
    ensure!(
        VIEWS_SQL.contains("ORDER BY change_seq DESC") && VIEWS_SQL.contains("WHERE op <> 'D'")
    );
    for (sql, mode) in [
        (SINK_MOR_SQL, "merge-on-read"),
        (SINK_COW_SQL, "copy-on-write"),
    ] {
        ensure!(sql.contains(&format!("write_mode = '{mode}'")));
        ensure!(
            sql.contains("type = 'upsert'") && sql.contains("primary_key = 'order_id,item_no'")
        );
        ensure!(sql.contains("FROM erp_order_item_live"));
    }
    ensure!(SINK_MOR_SQL.contains("enable_compaction = 'false'"));
    ensure!(SINK_COW_SQL.contains("enable_compaction = 'true'"));
    ensure!(SINK_PLAIN_SQL.contains("force_append_only = 'true'"));
    for sql in [SINK_MOR_SQL, SINK_COW_SQL, SINK_PLAIN_SQL] {
        // Without it RisingWave shuffles by partition and loses cross-partition updates (T46).
        ensure!(sql.contains("create_table_if_not_exists = 'true'"));
    }
    for name in [
        "summary",
        "success",
        "latest_run",
        "read_two_step",
        "read_one_step",
    ] {
        let sql = batch_sql(name, 7, "2026-12-01")?;
        ensure!(!sql.contains('{'), "unfilled placeholder in {name}: {sql}");
    }
    ensure!(split_sql(VIEWS_SQL).len() == 2);
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The probe.
// ---------------------------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker, the RisingWave and Stack J Spark images; ~2 h; run on rdl-dev2 inside /tmp/rdl-docker.lock"]
fn it_erp_probe() -> Result<()> {
    let mut hns = Harness::new()?;
    let total_started = Instant::now();
    let n = env_u64("RDL_IT_ERP_ROWS", 10_000_000) as u32;
    let note_len = env_u64("RDL_IT_ERP_NOTE_LEN", 110) as usize;
    let mut reference = Reference {
        n,
        note_len,
        overrides: HashMap::new(),
        late: Vec::new(),
    };
    hns.log(&format!("results in {}", hns.out.display()));
    hns.record(&["params"], json!({
        "rows": n,
        "note_len": note_len,
        "risingwave_image": hns.rw_image,
        "spark_image": SPARK_IMAGE,
        "rdl_compactor_image": VersionsLock::read(&hns.repo)?.optional_image("rdl_compactor")?,
        "git_head": String::from_utf8_lossy(&Command::new("git").args(["rev-parse", "HEAD"]).current_dir(&hns.repo).output()?.stdout).trim(),
    }))?;
    hns.check_disk("start")?;

    // ---- setup -------------------------------------------------------------------------------
    let _teardown = Teardown {
        root: hns.root.clone(),
        out: hns.out.clone(),
        rw_image: hns.rw_image.clone(),
        rdl: PathBuf::from(env!("CARGO_BIN_EXE_rdl")),
    };
    let up = hns.rdl(&["up", "--timeout", "180"])?;
    hns.save("setup/rdl_up.txt", &up)?;
    let config = hns.config()?;
    let (access, secret) = config.s3_credentials();
    hns.secrets = vec![access.to_owned(), secret.to_owned()];
    let compose_up = hns
        .compose()
        .args(["up", "-d", "--wait", "--wait-timeout", "300"])
        .output()?;
    hns.save(
        "setup/compose_up.txt",
        &format!(
            "{}\n{}",
            String::from_utf8_lossy(&compose_up.stdout),
            String::from_utf8_lossy(&compose_up.stderr)
        ),
    )?;
    ensure!(
        compose_up.status.success(),
        "compose up failed, see setup/compose_up.txt"
    );
    let catalog = hns.catalog()?;
    hns.rt.block_on(create_tables(&catalog))?;
    // The Kafka source refuses a missing topic: create it (8 partitions) first.
    hns.rt.block_on(Producer::connect(note_len))?;
    hns.rw_exec(SYSTEM_SQL)?;
    hns.rw_exec(SOURCE_SQL)?;
    hns.rw_exec(VIEWS_SQL)?;
    hns.rw_exec(SINK_MOR_SQL)?;
    // CoW may be refused by v3.1.2: record the raw error and continue with MoR only.
    let cow_error = hns.rw_exec(SINK_COW_SQL).err().map(|e| format!("{e:#}"));
    hns.record(&["step1", "cow_sink_error"], json!(cow_error))?;
    let cow_ok = cow_error.is_none();
    hns.log("setup done");

    // ---- step 1: write correctness ----------------------------------------------------------
    let counts = case_counts(n);
    hns.record(&["step1", "case_counts"], json!(counts))?;
    let produce_started = Instant::now();
    let (sent, bytes) = hns.rt.block_on(async {
        let mut p = Producer::connect(note_len).await?;
        for wave in 0..5 {
            for key in 0..n {
                let pl = plan(key);
                if wave < pl.len {
                    p.push(key, pl.events[pl.emit[wave]]).await?;
                } else if wave == 4 && pl.dup {
                    p.push(key, pl.events[pl.emit[pl.len - 1]]).await?;
                }
            }
        }
        p.flush().await?;
        Ok::<_, anyhow::Error>((p.sent, p.bytes))
    })?;
    let produce_secs = produce_started.elapsed().as_secs_f64();
    hns.log(&format!("produced {sent} events in {produce_secs:.0}s"));
    let expected = reference.expected_totals();
    hns.record(
        &["step1", "produce"],
        json!({"events": sent, "json_bytes": bytes, "secs": produce_secs}),
    )?;
    hns.record(&["step1", "expected"], expected.to_json())?;
    let rw_secs = hns.wait_rw(&expected, Duration::from_secs(5400))?;
    hns.log(&format!(
        "RisingWave caught up {rw_secs:.0}s after the last event"
    ));
    hns.record(&["step1", "rw_caught_up_after_stop_secs"], json!(rw_secs))?;
    let mut tables = vec![T_MOR];
    if cow_ok {
        tables.push(T_COW);
    }
    let mut write_ok = BTreeMap::new();
    for &table in &tables {
        let wait = hns.wait_lake(table, &expected, Duration::from_secs(1800))?;
        hns.log(&format!("{table} lake totals: {wait}"));
        hns.record(&["step1", table, "lake_correct_after_rw_secs"], wait)?;
        hns.record(&["step1", table, "files"], hns.table_stats(table)?)?;
        hns.check_disk("step1_spark")?;
        let spark = hns.compare_spark(&reference, table, "step1")?;
        hns.log(&format!("{table} spark match={}", spark.ok));
        write_ok.insert(table, spark.ok);
        hns.record(&["step1", table, "spark_compare"], spark.json)?;
    }
    hns.record(&["step1", "write_correct"], json!(write_ok))?;
    if !write_ok.values().any(|ok| *ok) {
        bail!(
            "STOP (card rule, gate G5): neither MoR nor CoW matches the reference; see summary.json"
        );
    }

    // ---- step 2a: control table without delete files ---------------------------------------
    hns.check_disk("step2")?;
    let plain_started = Instant::now();
    hns.rw_exec(SINK_PLAIN_SQL)?;
    let plain_wait = hns.wait_lake(T_PLAIN, &expected, Duration::from_secs(1800))?;
    hns.rw_exec("DROP SINK erp_plain_sink")?;
    hns.record(
        &["step2", "plain_build"],
        json!({"secs": plain_started.elapsed().as_secs_f64(), "wait": plain_wait}),
    )?;
    hns.record(&["step2", T_PLAIN, "files"], hns.table_stats(T_PLAIN)?)?;

    // ---- step 2: rdl sql correctness and speed ----------------------------------------------
    let mut all = tables.clone();
    all.push(T_PLAIN);
    for &table in &all {
        let cmp = hns.compare_rdl(&reference, table)?;
        hns.log(&format!("rdl sql {table} match={}", cmp.ok));
        let ok = cmp.ok;
        hns.record(&["step2", table, "rdl_compare"], cmp.json)?;
        if !ok && write_ok.get(table).copied().unwrap_or(true) {
            bail!(
                "STOP (card rule): rdl sql returned wrong data for {table} while Spark matched; see summary.json"
            );
        }
        let timing = hns.timed_queries(&reference, table, "step2")?;
        hns.record(&["step2", table, "timing"], timing)?;
    }

    // ---- step 4: partition pruning (MoR still has its delete files) -------------------------
    for table in [T_PLAIN, T_MOR] {
        let p = hns.pruning(table)?;
        hns.record(&["step4", table], p)?;
    }
    hns.record(&["step4", "rustfs_object_stats"], json!("RustFS 1.0.7 exposes per-request counters only through its OTLP metrics exporter, which this stack does not run; not measured"))?;

    // ---- step 3a: first compaction ------------------------------------------------------------
    hns.check_disk("step3a")?;
    hns.record(&["step3a", "A", "before"], hns.table_stats(T_MOR)?)?;
    let a = hns.rdl_compact(T_MOR, "3a_mor")?;
    hns.log(&format!("3a rdl compact: {a}"));
    hns.record(&["step3a", "A", "rdl_compact"], a)?;
    hns.record(&["step3a", "A", "after"], hns.table_stats(T_MOR)?)?;
    let cmp = hns.compare_rdl(&reference, T_MOR)?;
    let a_ok = cmp.ok;
    hns.record(&["step3a", "A", "rdl_compare"], cmp.json)?;
    if !a_ok {
        let spark = hns.compare_spark(&reference, T_MOR, "step3a")?;
        let spark_ok = spark.ok;
        hns.record(&["step3a", "A", "spark_compare"], spark.json)?;
        bail!(
            "STOP (card rule): MoR data wrong after rdl compact (spark match={spark_ok}); see summary.json"
        );
    }
    hns.record(
        &["step3a", "A", "timing"],
        hns.timed_queries(&reference, T_MOR, "step3a")?,
    )?;
    if cow_ok {
        hns.record(&["step3a", "B", "files"], hns.table_stats(T_COW)?)?;
        let cmp = hns.compare_rdl(&reference, T_COW)?;
        let ok = cmp.ok;
        hns.record(&["step3a", "B", "rdl_compare"], cmp.json)?;
        ensure!(
            ok,
            "STOP (card rule): CoW data wrong after RisingWave compaction"
        );
        hns.record(
            &["step3a", "B", "timing"],
            hns.timed_queries(&reference, T_COW, "step3a")?,
        )?;
    }

    // ---- step 3b: update/delete rows inside the big files, compact again ---------------------
    hns.check_disk("step3b")?;
    let mor_files = hns.table_stats(T_MOR)?;
    let big_files = mor_files["main"]["data_files_ge_96mib"]["files"]
        .as_u64()
        .unwrap_or(0);
    hns.record(&["step3b", "A", "big_files_before"], json!(big_files))?;
    // Smoke runs (small RDL_IT_ERP_ROWS) set RDL_IT_ERP_SMOKE=1 to exercise the later steps;
    // their 3b result does not answer the card's question.
    ensure!(
        big_files > 0 || env_u64("RDL_IT_ERP_SMOKE", 0) == 1,
        "STOP: no data file >= 96 MiB after 3a; rerun with more RDL_IT_ERP_ROWS"
    );
    let mut changes_3b = Vec::new();
    for key in 0..n {
        if reference.live(key).is_none() {
            continue;
        }
        let r = h(key, 0x3B) % 1000;
        let kind = if r < 5 {
            Kind::Update
        } else if r < 10 {
            Kind::Delete
        } else {
            continue;
        };
        if let Some(ev) = reference.change(key, kind, 0x3B1) {
            changes_3b.push((key, ev));
        }
    }
    let updates_3b = changes_3b
        .iter()
        .filter(|(_, e)| e.kind == Kind::Update)
        .count();
    hns.record(
        &["step3b", "changes"],
        json!({"updates": updates_3b, "deletes": changes_3b.len() - updates_3b}),
    )?;
    let stop_3b = Instant::now();
    hns.rt.block_on(async {
        let mut p = Producer::connect(note_len).await?;
        for (key, ev) in &changes_3b {
            p.push(*key, *ev).await?;
        }
        p.flush().await
    })?;
    let expected = reference.expected_totals();
    hns.record(&["step3b", "expected"], expected.to_json())?;
    hns.wait_rw(&expected, Duration::from_secs(1800))?;
    let wait = hns.wait_lake(T_MOR, &expected, Duration::from_secs(1800))?;
    hns.record(&["step3b", "A", "lake_wait"], wait)?;
    hns.record(&["step3b", "A", "before_compact"], hns.table_stats(T_MOR)?)?;
    let a = hns.rdl_compact(T_MOR, "3b_mor")?;
    hns.log(&format!("3b rdl compact: {a}"));
    hns.record(&["step3b", "A", "rdl_compact"], a)?;
    hns.record(&["step3b", "A", "after_compact"], hns.table_stats(T_MOR)?)?;
    let cmp = hns.compare_rdl(&reference, T_MOR)?;
    let ok = cmp.ok;
    hns.record(&["step3b", "A", "rdl_compare"], cmp.json)?;
    ensure!(
        ok,
        "STOP (card rule): MoR data wrong after the 3b compaction"
    );
    if cow_ok {
        let wait = hns.wait_lake(T_COW, &expected, Duration::from_secs(1800))?;
        hns.record(
            &["step3b", "B", "lake_wait_from_stop_secs"],
            json!(stop_3b.elapsed().as_secs_f64()),
        )?;
        hns.record(&["step3b", "B", "lake_wait"], wait)?;
        hns.record(&["step3b", "B", "files"], hns.table_stats(T_COW)?)?;
        let cmp = hns.compare_rdl(&reference, T_COW)?;
        let ok = cmp.ok;
        hns.record(&["step3b", "B", "rdl_compare"], cmp.json)?;
        ensure!(
            ok,
            "STOP (card rule): CoW data wrong after RisingWave compaction in 3b"
        );
    }

    // ---- step 3c: compact while writing -------------------------------------------------------
    hns.check_disk("step3c")?;
    let soak_secs = env_u64("RDL_IT_ERP_SOAK_SECS", 600);
    let rate = env_u64("RDL_IT_ERP_SOAK_RATE", 1000);
    let every = env_u64("RDL_IT_ERP_COMPACT_EVERY_SECS", 60);
    let soak_since = unix_secs();
    let mut soak_events = Vec::with_capacity((soak_secs * rate) as usize);
    for i in 0..(soak_secs * rate) {
        let key = (h(i as u32, 0x3C) % u64::from(n)) as u32;
        let r = h(i as u32, 0x3C1) % 10;
        let kind = if reference.live(key).is_none() {
            Kind::Reinsert
        } else if r < 6 {
            Kind::Update
        } else if r < 8 {
            Kind::Move
        } else if r < 9 {
            Kind::Delete
        } else {
            Kind::Cancel
        };
        if let Some(ev) = reference.change(key, kind, 0x3C2 + i) {
            soak_events.push((key, ev));
        }
    }
    let stop_flag = Arc::new(AtomicBool::new(false));
    let compactor = {
        let stop_flag = stop_flag.clone();
        let root = hns.root.clone();
        let out = hns.out.clone();
        let secrets = hns.secrets.clone();
        thread::spawn(move || {
            let mut runs = Vec::new();
            let mut i = 0;
            while !stop_flag.load(Ordering::Relaxed) {
                let started = Instant::now();
                let mut cmd = Command::new(env!("CARGO_BIN_EXE_rdl"));
                cmd.current_dir(&root)
                    .arg("--project-dir")
                    .arg(&root)
                    .args([
                        "compact",
                        &format!("{NS}.{T_MOR}"),
                        "--target-file-size",
                        "128MB",
                    ]);
                for key in RDL_ENV_KEYS {
                    cmd.env_remove(key);
                }
                let result = cmd.output();
                let wall = started.elapsed().as_secs_f64();
                match result {
                    Ok(o) => {
                        let mut text = String::from_utf8_lossy(&o.stdout).into_owned();
                        text.push_str(&String::from_utf8_lossy(&o.stderr));
                        for s in &secrets {
                            text = text.replace(s.as_str(), "<redacted>");
                        }
                        let _ = fs::create_dir_all(out.join("compact"));
                        let _ = fs::write(out.join(format!("compact/3c_{i:02}.txt")), &text);
                        let lower = text.to_lowercase();
                        runs.push(json!({
                            "run": i,
                            "exit_ok": o.status.success(),
                            "wall_secs": wall,
                            "skipped": lower.contains("skip"),
                            "conflict_mentions": lower.matches("conflict").count(),
                            "retry_mentions": lower.matches("retry").count(),
                        }));
                    }
                    Err(e) => runs.push(json!({"run": i, "spawn_error": e.to_string()})),
                }
                i += 1;
                let wait_until = started + Duration::from_secs(every);
                while Instant::now() < wait_until && !stop_flag.load(Ordering::Relaxed) {
                    thread::sleep(Duration::from_millis(500));
                }
            }
            runs
        })
    };
    let soak_started = Instant::now();
    let produced = hns.rt.block_on(async {
        let mut p = Producer::connect(note_len).await?;
        let per_tick = rate as usize;
        for (tick, chunk) in soak_events.chunks(per_tick).enumerate() {
            for (key, ev) in chunk {
                p.push(*key, *ev).await?;
            }
            p.flush().await?;
            let next = soak_started + Duration::from_secs(tick as u64 + 1);
            tokio::time::sleep_until(tokio::time::Instant::from_std(next)).await;
        }
        Ok::<_, anyhow::Error>(p.sent)
    })?;
    stop_flag.store(true, Ordering::Relaxed);
    let runs = compactor
        .join()
        .map_err(|_| anyhow::anyhow!("compaction loop panicked"))?;
    let soak_wall = soak_started.elapsed().as_secs_f64();
    hns.log(&format!(
        "3c produced {produced} events in {soak_wall:.0}s, {} compactions",
        runs.len()
    ));
    let failed = runs.iter().filter(|r| r["exit_ok"] == json!(false)).count();
    hns.record(
        &["step3c", "A", "compactions"],
        json!({"runs": runs.len(), "failed": failed, "detail": runs}),
    )?;
    hns.record(
        &["step3c", "produce"],
        json!({"events": produced, "secs": soak_wall, "rate": rate}),
    )?;
    let expected = reference.expected_totals();
    hns.record(&["step3c", "expected"], expected.to_json())?;
    let stop_3c = Instant::now();
    hns.wait_rw(&expected, Duration::from_secs(1800))?;
    for &table in &tables {
        let wait = hns.wait_lake(table, &expected, Duration::from_secs(1800))?;
        let plan_key = if table == T_MOR { "A" } else { "B" };
        hns.record(
            &["step3c", plan_key, "lake_wait_from_stop_secs"],
            json!(stop_3c.elapsed().as_secs_f64()),
        )?;
        hns.record(&["step3c", plan_key, "lake_wait"], wait)?;
        hns.record(&["step3c", plan_key, "files"], hns.table_stats(table)?)?;
        let cmp = hns.compare_rdl(&reference, table)?;
        let ok = cmp.ok;
        hns.record(&["step3c", plan_key, "rdl_compare"], cmp.json)?;
        let spark = hns.compare_spark(&reference, table, "step3c")?;
        let spark_ok = spark.ok;
        hns.record(&["step3c", plan_key, "spark_compare"], spark.json)?;
        ensure!(
            ok && spark_ok,
            "STOP (card rule): {table} wrong after compacting while writing"
        );
    }
    hns.record(
        &["step3c", "risingwave_logs"],
        hns.rw_log_counts(soak_since, "3c")?,
    )?;

    // ---- step 5: reruns with run_id -----------------------------------------------------------
    hns.check_disk("step5")?;
    let read_all = |hns: &Harness| -> Result<(Vec<String>, Vec<String>)> {
        let mut two = Vec::new();
        let mut one = Vec::new();
        for d in DATES {
            let (rows, _) = hns.sql_csv(&batch_sql("latest_run", 0, d)?)?;
            let run_id: i64 = rows.first().and_then(|r| r.parse().ok()).unwrap_or(-1);
            let (r2, _) = hns.sql_csv(&batch_sql("read_two_step", run_id, d)?)?;
            let (r1, _) = hns.sql_csv(&batch_sql("read_one_step", 0, d)?)?;
            two.extend(r2.into_iter().map(|r| format!("run {run_id}: {r}")));
            one.extend(r1);
        }
        Ok((two, one))
    };
    let want = |r: &Reference| -> Vec<String> {
        let t = r.expected_totals();
        DATES
            .iter()
            .zip(t.by_date)
            .map(|(d, (n, a))| format!("{d},{n},{}.{:02}", a / 100, a % 100))
            .collect()
    };
    let strip_run = |rows: &[String]| -> Vec<String> {
        rows.iter()
            .map(|r| r.split_once(": ").map_or(r.clone(), |(_, v)| v.to_owned()))
            .collect()
    };
    let run_batch = |hns: &Harness, run_id: i64, dates: &[&str]| -> Result<()> {
        for d in dates {
            hns.sql_text(&batch_sql("summary", run_id, d)?)?;
            hns.sql_text(&batch_sql("success", run_id, d)?)?;
        }
        Ok(())
    };
    let mut rerun = json!({});
    // 1. normal run
    run_batch(&hns, 1, &DATES)?;
    let (two1, one1) = read_all(&hns)?;
    let ok1 = strip_run(&two1) == want(&reference) && one1 == want(&reference);
    rerun["case1_normal"] =
        json!({"two_step": two1, "one_step": one1, "expected": want(&reference), "correct": ok1});
    // 2. same data again
    run_batch(&hns, 2, &DATES)?;
    let (two2, one2) = read_all(&hns)?;
    let ok2 = strip_run(&two2) == strip_run(&two1) && one2 == one1;
    rerun["case2_repeat"] = json!({"two_step": two2, "one_step": one2, "same_as_case1": ok2});
    // 3. late rows for an old date, rerun that date
    let late_start = reference.key_space();
    reference.late.push((late_start, LATE_ROWS, 0));
    let late_events: Vec<(u32, Ev)> = (late_start..late_start + LATE_ROWS)
        .map(|k| {
            (
                k,
                Ev {
                    seq: 1,
                    kind: Kind::Insert,
                    date: 0,
                },
            )
        })
        .collect();
    hns.rt.block_on(async {
        let mut p = Producer::connect(note_len).await?;
        for (k, ev) in &late_events {
            p.push(*k, *ev).await?;
        }
        p.flush().await
    })?;
    let expected = reference.expected_totals();
    hns.wait_rw(&expected, Duration::from_secs(1800))?;
    hns.wait_lake(T_MOR, &expected, Duration::from_secs(1800))?;
    run_batch(&hns, 3, &[DATES[0]])?;
    let (two3, one3) = read_all(&hns)?;
    let ok3 = strip_run(&two3) == want(&reference) && one3 == want(&reference);
    rerun["case3_late_rows_rerun"] =
        json!({"two_step": two3, "one_step": one3, "expected": want(&reference), "correct": ok3});
    // 4. late rows for another date, run killed half way: readers keep the last success
    let late2 = reference.key_space();
    reference.late.push((late2, LATE_ROWS, 1));
    hns.rt.block_on(async {
        let mut p = Producer::connect(note_len).await?;
        for k in late2..late2 + LATE_ROWS {
            p.push(
                k,
                Ev {
                    seq: 1,
                    kind: Kind::Insert,
                    date: 1,
                },
            )
            .await?;
        }
        p.flush().await
    })?;
    let expected = reference.expected_totals();
    hns.wait_rw(&expected, Duration::from_secs(1800))?;
    hns.wait_lake(T_MOR, &expected, Duration::from_secs(1800))?;
    // run 4 finishes the first date, then is killed while writing the second one.
    run_batch(&hns, 4, &[DATES[0]])?;
    let mut child = hns
        .rdl_cmd(&["sql", "-e", &batch_sql("summary", 4, DATES[1])?])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    thread::sleep(Duration::from_millis(1500));
    let killed_running = child.try_wait()?.is_none();
    child.kill().ok();
    let _ = child.wait();
    let (half_rows, _) = hns.sql_csv(&format!(
        "SELECT CAST(delivery_date AS VARCHAR) AS d, count(*) AS n FROM {NS}.{T_SUMMARY} WHERE run_id = 4 GROUP BY delivery_date ORDER BY d"
    ))?;
    let (two4, one4) = read_all(&hns)?;
    // Last successful results: date 1 from run 4, date 2 still from run 2 (stale on purpose).
    let mut want4 = want(&reference);
    want4[1] = strip_run(&two3)[1].clone();
    let ok4a = strip_run(&two4) == want4 && one4 == want4;
    run_batch(&hns, 5, &DATES)?;
    let (two5, one5) = read_all(&hns)?;
    let ok4b = strip_run(&two5) == want(&reference) && one5 == want(&reference);
    rerun["case4_killed"] = json!({
        "killed_while_running": killed_running,
        "run4_summary_rows_by_date": half_rows,
        "after_kill_two_step": two4,
        "after_kill_one_step": one4,
        "expected_last_success": want4,
        "after_kill_correct": ok4a,
        "rerun_two_step": two5,
        "rerun_one_step": one5,
        "rerun_correct": ok4b,
    });
    let explain_two = hns.sql_text(&format!(
        "EXPLAIN {}",
        batch_sql("read_two_step", 5, DATES[0])?
    ))?;
    let explain_one = hns.sql_text(&format!(
        "EXPLAIN {}",
        batch_sql("read_one_step", 0, DATES[0])?
    ))?;
    hns.save("explain/rerun_two_step.txt", &explain_two)?;
    hns.save("explain/rerun_one_step.txt", &explain_one)?;
    rerun["explain_two_step"] = json!(hns.redact(&explain_two));
    rerun["explain_one_step"] = json!(hns.redact(&explain_one));
    hns.record(&["step5"], rerun)?;
    hns.record(
        &["total_secs"],
        json!(total_started.elapsed().as_secs_f64()),
    )?;
    hns.log("done");
    ensure!(
        ok1 && ok2 && ok3 && ok4a && ok4b,
        "rerun cases failed; see summary.json step5"
    );
    Ok(())
}
