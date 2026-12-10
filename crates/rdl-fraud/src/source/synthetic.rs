//! Built-in deterministic generator (FRAUD.md "压测发生器").
//!
//! - `accounts` accounts with long-tail activity (bounded power law with exponent `account_zipf_s` over groups of
//!   `account_group_size` accounts, uniform inside a group),
//!   `merchants` merchants (exponent `merchant_zipf_s`), Poisson arrivals at the target rate.
//! - Per-account attributes (home city, two devices, mean amount) are pure functions of
//!   `(seed, account index)`, so nothing per account is stored.
//! - W1 scenarios, one per `scenario_every` arrivals on average: `burst` (6–10 txns within
//!   10 s), `card_test` (3–5 txns ≤ 1.00 then a large one, all within 10 min), `stolen` (new
//!   device, 20 × mean amount), `geo` (two txns 5 min apart in different cities).
//! - W2 scenarios: `fan_in` / `fan_out` (10–14 distinct counterparties), `structuring`
//!   (3–5 transfers in [9000.00, 10000.00)).
//!
//! The same seed and rate always produce the same sequence. Event times are relative (ms since
//! the run start); the loader adds the start time.

use std::{cmp::Reverse, collections::BinaryHeap};

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};

use crate::{
    event::{Label, Scheduled, Transfer, Txn},
    features::CATEGORIES,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SyntheticConfig {
    pub seed: u64,
    pub accounts: u64,
    pub merchants: u64,
    pub cities: u64,
    pub banks: u64,
    pub account_zipf_s: f64,
    /// Accounts per activity group (the power law ranks groups, not single accounts).
    pub account_group_size: u64,
    pub merchant_zipf_s: f64,
    /// Mean number of arrivals between injected scenarios.
    pub scenario_every: u64,
    /// First account id (ids are `account_id_base + index`).
    pub account_id_base: i64,
    /// Events used to build long-term profiles (W1 history).
    pub history_events: u64,
    /// Rate used to lay out the history (events/s).
    pub history_rate: f64,
}

impl Default for SyntheticConfig {
    fn default() -> Self {
        Self {
            seed: 20_261_209,
            accounts: 1_000_000,
            merchants: 50_000,
            cities: 2_000,
            banks: 200,
            account_zipf_s: 1.0,
            account_group_size: 1_000,
            merchant_zipf_s: 0.9,
            scenario_every: 2_000,
            account_id_base: 1_000_000,
            history_events: 3_000_000,
            // 3 M events spread over 30 days (the profile window).
            history_rate: 3_000_000.0 / (30.0 * 86_400.0),
        }
    }
}

/// Probe accounts never appear in the generated population.
pub const PROBE_ACCOUNT_BASE: i64 = 9_000_000_000;
/// Probe transaction ids are offset so they never collide with generated ids.
pub const PROBE_TXN_ID_BASE: i64 = 8_000_000_000_000;

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn unit(h: u64) -> f64 {
    ((h >> 11) as f64 + 0.5) / (1u64 << 53) as f64
}

fn std_normal(h1: u64, h2: u64) -> f64 {
    (-2.0 * unit(h1).ln()).sqrt() * (std::f64::consts::TAU * unit(h2)).cos()
}

/// Per-account attributes derived from `(seed, index)`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AccountAttrs {
    pub account_id: i64,
    pub home_city: i64,
    pub devices: [i64; 2],
    pub mean_cents: f64,
    pub bank: i64,
}

impl SyntheticConfig {
    pub fn attrs(&self, index: u64) -> AccountAttrs {
        let h = |k: u64| splitmix(self.seed ^ splitmix(index.wrapping_mul(8).wrapping_add(k)));
        let account_id = self.account_id_base + index as i64;
        let mean_cents = (4_000f64.ln() + 0.7 * std_normal(h(2), h(3)))
            .exp()
            .clamp(200.0, 200_000.0);
        AccountAttrs {
            account_id,
            home_city: (h(1) % self.cities.max(1)) as i64,
            devices: [account_id * 4, account_id * 4 + 1],
            mean_cents,
            bank: (h(4) % self.banks.max(1)) as i64 + 1,
        }
    }

    /// Device id never seen in any history (stolen-card scenario).
    pub fn foreign_device(account_id: i64, scenario: i64) -> i64 {
        -(account_id * 1_000 + scenario % 1_000) - 1
    }
}

/// Bounded power-law rank in `[0, n)` (continuous inverse-CDF approximation of Zipf).
fn power_law_rank(u: f64, n: u64, s: f64) -> u64 {
    let nf = n as f64;
    let x = if (s - 1.0).abs() < 1e-9 {
        nf.powf(u)
    } else {
        let e = 1.0 - s;
        (1.0 + u * (nf.powf(e) - 1.0)).powf(1.0 / e)
    };
    (x.floor() as u64).saturating_sub(1).min(n - 1)
}

/// Scatter popular ranks over the id space with a multiplier coprime to `n`.
fn scatter(rank: u64, n: u64, mult: u64) -> u64 {
    let g = gcd(mult % n, n);
    if g == 1 {
        ((rank as u128 * mult as u128) % n as u128) as u64
    } else {
        rank
    }
}

fn gcd(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

fn exp_gap_us(rng: &mut ChaCha8Rng, rate: f64) -> u64 {
    let u: f64 = rng.random::<f64>().max(f64::MIN_POSITIVE);
    (-u.ln() * 1e6 / rate).round() as u64
}

fn lognormal_cents(rng: &mut ChaCha8Rng, mean: f64, sigma: f64) -> i64 {
    let z = std_normal(rng.random(), rng.random());
    ((mean * (sigma * z - sigma * sigma / 2.0).exp()).round() as i64).max(1)
}

struct Pending<E> {
    offset_us: u64,
    seq: u64,
    event: E,
    label: Label,
}

impl<E> PartialEq for Pending<E> {
    fn eq(&self, other: &Self) -> bool {
        (self.offset_us, self.seq) == (other.offset_us, other.seq)
    }
}
impl<E> Eq for Pending<E> {}
impl<E> PartialOrd for Pending<E> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl<E> Ord for Pending<E> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.offset_us, self.seq).cmp(&(other.offset_us, other.seq))
    }
}

/// Merges the Poisson stream with scheduled scenario events.
struct Core<E> {
    cfg: SyntheticConfig,
    rng: ChaCha8Rng,
    rate: f64,
    duration_us: u64,
    clock_us: u64,
    seq: u64,
    next_id: i64,
    scenario: i64,
    heap: BinaryHeap<Reverse<Pending<E>>>,
    done: bool,
}

impl<E> Core<E> {
    fn new(cfg: SyntheticConfig, rate: f64, duration_us: u64, stream: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(splitmix(cfg.seed ^ stream));
        let first = exp_gap_us(&mut rng, rate.max(1e-9));
        Self {
            cfg,
            rng,
            rate: rate.max(1e-9),
            duration_us,
            clock_us: first,
            seq: 0,
            next_id: 1,
            scenario: 0,
            heap: BinaryHeap::new(),
            done: false,
        }
    }

    fn push(&mut self, offset_us: u64, event: E, label: Label) {
        self.seq += 1;
        self.heap.push(Reverse(Pending {
            offset_us,
            seq: self.seq,
            event,
            label,
        }));
    }

    /// Activity-weighted account: a power-law rank over groups of `account_group_size`
    /// accounts, then a uniform account inside the group (bounds the busiest account's rate).
    fn account(&mut self) -> AccountAttrs {
        let u: f64 = self.rng.random();
        let n = self.cfg.accounts.max(1);
        let g = self.cfg.account_group_size.clamp(1, n);
        let groups = n.div_ceil(g);
        let rank = power_law_rank(u, groups, self.cfg.account_zipf_s);
        let within = self.rng.random_range(0..g);
        let idx = (rank * g + within).min(n - 1);
        self.cfg.attrs(scatter(idx, n, 999_983))
    }

    fn uniform_account(&mut self) -> AccountAttrs {
        let i = self.rng.random_range(0..self.cfg.accounts.max(1));
        self.cfg.attrs(i)
    }

    fn label(fraud_type: &str, scenario: i64, step: i64) -> Label {
        Label {
            id: 0,
            is_fraud: true,
            fraud_type: fraud_type.into(),
            scenario_id: scenario,
            step,
            original_id: String::new(),
        }
    }
}

/// Generator interface shared by both workloads.
trait Workload: Sized {
    type Event: Clone;
    fn normal(core: &mut Core<Self::Event>, at: u64) -> (Self::Event, Label);
    fn scenario(core: &mut Core<Self::Event>, at: u64);
    fn assign_id(e: &mut Self::Event, id: i64, at_us: u64);
}

fn next_event<W: Workload>(core: &mut Core<W::Event>) -> Option<Scheduled<W::Event>> {
    loop {
        if core.done {
            return None;
        }
        let heap_first = core
            .heap
            .peek()
            .is_some_and(|Reverse(p)| p.offset_us <= core.clock_us);
        let (offset_us, mut event, mut label) = if heap_first {
            let Reverse(p) = core.heap.pop()?;
            (p.offset_us, p.event, p.label)
        } else {
            let at = core.clock_us;
            core.clock_us += exp_gap_us(&mut core.rng, core.rate);
            let every = core.cfg.scenario_every.max(1);
            if core.rng.random_range(0..every) == 0 {
                W::scenario(core, at);
                continue;
            }
            let (e, l) = W::normal(core, at);
            (at, e, l)
        };
        if offset_us >= core.duration_us {
            core.done = true;
            return None;
        }
        let id = core.next_id;
        core.next_id += 1;
        W::assign_id(&mut event, id, offset_us);
        label.id = id;
        return Some(Scheduled {
            offset_us,
            event,
            label,
        });
    }
}

struct W1;

impl W1 {
    fn txn(core: &mut Core<Txn>, a: &AccountAttrs, amount: i64, city: i64, device: i64) -> Txn {
        let n = core.cfg.merchants.max(1);
        let u: f64 = core.rng.random();
        let m = scatter(power_law_rank(u, n, core.cfg.merchant_zipf_s), n, 49_999) as i64;
        let category =
            CATEGORIES[(splitmix(m as u64 ^ core.cfg.seed) % CATEGORIES.len() as u64) as usize];
        Txn {
            txn_id: 0,
            event_time: 0,
            account_id: a.account_id,
            merchant_id: m + 1,
            category: category.to_owned(),
            amount_cents: amount,
            city_id: city,
            device_id: device,
            channel: super::sparkov::channel_for(category).to_owned(),
        }
    }
}

impl Workload for W1 {
    type Event = Txn;

    fn normal(core: &mut Core<Txn>, _at: u64) -> (Txn, Label) {
        let a = core.account();
        let amount = lognormal_cents(&mut core.rng, a.mean_cents, 0.8);
        let city = if core.rng.random_range(0..100) < 95 {
            a.home_city
        } else {
            core.rng.random_range(0..core.cfg.cities.max(1)) as i64
        };
        let device = if core.rng.random_range(0..100) < 97 {
            a.devices[0]
        } else {
            a.devices[1]
        };
        (W1::txn(core, &a, amount, city, device), Label::normal(0))
    }

    fn scenario(core: &mut Core<Txn>, at: u64) {
        core.scenario += 1;
        let sid = core.scenario;
        let kind = core.rng.random_range(0..4);
        // Stolen-card and geo scenarios need a long-term profile / prior activity, so they pick
        // an activity-weighted account; bursts and card testing pick any account.
        let a = if kind >= 2 {
            core.account()
        } else {
            core.uniform_account()
        };
        match kind {
            0 => {
                let n = core.rng.random_range(6..=10);
                let mut t = at;
                for step in 0..n {
                    let amount = lognormal_cents(&mut core.rng, a.mean_cents, 0.5);
                    let e = W1::txn(core, &a, amount, a.home_city, a.devices[0]);
                    core.push(t, e, Core::<Txn>::label("burst", sid, step));
                    t += core.rng.random_range(300_000..=1_100_000);
                }
            }
            1 => {
                let k = core.rng.random_range(3..=5);
                let mut t = at;
                for step in 0..k {
                    let amount = core.rng.random_range(1..=100);
                    let e = W1::txn(core, &a, amount, a.home_city, a.devices[0]);
                    core.push(t, e, Core::<Txn>::label("card_test", sid, step));
                    t += core.rng.random_range(20_000_000..=90_000_000);
                }
                let amount = core.rng.random_range(20_000..=200_000);
                let e = W1::txn(core, &a, amount, a.home_city, a.devices[0]);
                core.push(t, e, Core::<Txn>::label("card_test", sid, k));
            }
            2 => {
                let amount = (a.mean_cents * 20.0).round() as i64;
                let device = SyntheticConfig::foreign_device(a.account_id, sid);
                let e = W1::txn(core, &a, amount, a.home_city, device);
                core.push(at, e, Core::<Txn>::label("stolen", sid, 0));
            }
            _ => {
                let cities = core.cfg.cities.max(2) as i64;
                let far = (a.home_city + 1 + core.rng.random_range(0..cities - 1)) % cities;
                let amt1 = lognormal_cents(&mut core.rng, a.mean_cents, 0.5);
                let e1 = W1::txn(core, &a, amt1, a.home_city, a.devices[0]);
                core.push(at, e1, Core::<Txn>::label("geo", sid, 0));
                let amt2 = lognormal_cents(&mut core.rng, a.mean_cents, 0.5);
                let e2 = W1::txn(core, &a, amt2, far, a.devices[0]);
                core.push(at + 300_000_000, e2, Core::<Txn>::label("geo", sid, 1));
            }
        }
    }

    fn assign_id(e: &mut Txn, id: i64, at_us: u64) {
        e.txn_id = id;
        e.event_time = (at_us / 1000) as i64;
    }
}

struct W2;

const CURRENCIES: [&str; 3] = ["US Dollar", "Euro", "UK Pound"];
const FORMATS: [(&str, u32); 6] = [
    ("ACH", 30),
    ("Cheque", 20),
    ("Credit Card", 20),
    ("Cash", 15),
    ("Wire", 10),
    ("Reinvestment", 5),
];

impl W2 {
    fn transfer(
        core: &mut Core<Transfer>,
        from: &AccountAttrs,
        to: &AccountAttrs,
        amount: i64,
    ) -> Transfer {
        let c = core.rng.random_range(0..100);
        let currency = if c < 90 {
            CURRENCIES[0]
        } else {
            CURRENCIES[1 + (c % 2) as usize]
        };
        let mut pick = core.rng.random_range(0..100u32);
        let mut format = FORMATS[0].0;
        for (name, w) in FORMATS {
            if pick < w {
                format = name;
                break;
            }
            pick -= w;
        }
        Transfer {
            transfer_id: 0,
            event_time: 0,
            from_account: from.account_id,
            to_account: to.account_id,
            from_bank: from.bank,
            to_bank: to.bank,
            amount_cents: amount,
            currency: currency.to_owned(),
            payment_format: format.to_owned(),
        }
    }
}

impl Workload for W2 {
    type Event = Transfer;

    fn normal(core: &mut Core<Transfer>, _at: u64) -> (Transfer, Label) {
        let from = core.account();
        let mut to = core.account();
        if to.account_id == from.account_id {
            let next =
                (to.account_id - core.cfg.account_id_base + 1) as u64 % core.cfg.accounts.max(1);
            to = core.cfg.attrs(next);
        }
        let amount = lognormal_cents(&mut core.rng, 30_000.0, 1.2);
        (W2::transfer(core, &from, &to, amount), Label::normal(0))
    }

    fn scenario(core: &mut Core<Transfer>, at: u64) {
        core.scenario += 1;
        let sid = core.scenario;
        let hub = core.uniform_account();
        let mut t = at;
        match core.rng.random_range(0..3) {
            kind @ (0 | 1) => {
                let k = core.rng.random_range(10..=14);
                let name = if kind == 0 { "fan_in" } else { "fan_out" };
                for step in 0..k {
                    let other = core.uniform_account();
                    let amount = lognormal_cents(&mut core.rng, 50_000.0, 0.6);
                    let e = if kind == 0 {
                        W2::transfer(core, &other, &hub, amount)
                    } else {
                        W2::transfer(core, &hub, &other, amount)
                    };
                    core.push(t, e, Core::<Transfer>::label(name, sid, step));
                    t += core.rng.random_range(1_000_000..=30_000_000);
                }
            }
            _ => {
                let k = core.rng.random_range(3..=5);
                for step in 0..k {
                    let other = core.uniform_account();
                    let amount = core.rng.random_range(900_000..=999_999);
                    let e = W2::transfer(core, &hub, &other, amount);
                    core.push(t, e, Core::<Transfer>::label("structuring", sid, step));
                    t += core.rng.random_range(1_000_000..=20_000_000);
                }
            }
        }
    }

    fn assign_id(e: &mut Transfer, id: i64, at_us: u64) {
        e.transfer_id = id;
        e.event_time = (at_us / 1000) as i64;
    }
}

/// W1 transaction generator.
pub struct TxnGenerator(Core<Txn>);

impl TxnGenerator {
    pub fn new(cfg: SyntheticConfig, rate: f64, duration_us: u64) -> Self {
        Self(Core::new(cfg, rate, duration_us, 0x5731))
    }
}

impl Iterator for TxnGenerator {
    type Item = Scheduled<Txn>;
    fn next(&mut self) -> Option<Self::Item> {
        next_event::<W1>(&mut self.0)
    }
}

/// W2 transfer generator.
pub struct TransferGenerator(Core<Transfer>);

impl TransferGenerator {
    pub fn new(cfg: SyntheticConfig, rate: f64, duration_us: u64) -> Self {
        Self(Core::new(cfg, rate, duration_us, 0x5732))
    }
}

impl Iterator for TransferGenerator {
    type Item = Scheduled<Transfer>;
    fn next(&mut self) -> Option<Self::Item> {
        next_event::<W2>(&mut self.0)
    }
}

/// Fraud-free W1 history for long-term profiles: `history_events` events from a separate
/// random stream, with scenario injection disabled.
pub fn history(cfg: &SyntheticConfig) -> Vec<Scheduled<Txn>> {
    let hist_cfg = SyntheticConfig {
        scenario_every: u64::MAX,
        ..cfg.clone()
    };
    let mut core = Core::<Txn>::new(hist_cfg, cfg.history_rate.max(1e-6), u64::MAX, 0x4157);
    let mut out = Vec::with_capacity(cfg.history_events as usize);
    while (out.len() as u64) < cfg.history_events {
        match next_event::<W1>(&mut core) {
            Some(s) => out.push(s),
            None => break,
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn small() -> SyntheticConfig {
        SyntheticConfig {
            accounts: 10_000,
            merchants: 500,
            cities: 50,
            scenario_every: 50,
            history_events: 5_000,
            ..SyntheticConfig::default()
        }
    }

    #[test]
    fn same_seed_same_sequence() {
        let a: Vec<_> = TxnGenerator::new(small(), 1_000.0, 5_000_000).collect();
        let b: Vec<_> = TxnGenerator::new(small(), 1_000.0, 5_000_000).collect();
        assert_eq!(a, b);
        let other = SyntheticConfig { seed: 1, ..small() };
        let c: Vec<_> = TxnGenerator::new(other, 1_000.0, 5_000_000).collect();
        assert_ne!(a, c);
    }

    #[test]
    fn poisson_rate_ids_and_order() {
        let ev: Vec<_> = TxnGenerator::new(small(), 2_000.0, 10_000_000).collect();
        // ~20k events (plus scenario extras); allow ±5 %.
        assert!((19_000..=22_500).contains(&ev.len()), "len {}", ev.len());
        assert!(ev.windows(2).all(|w| w[0].offset_us <= w[1].offset_us));
        assert!(
            ev.iter()
                .enumerate()
                .all(|(i, s)| s.event.txn_id == i as i64 + 1)
        );
        assert!(
            ev.iter()
                .all(|s| s.event.event_time == (s.offset_us / 1000) as i64)
        );
        assert!(ev.iter().all(|s| s.offset_us < 10_000_000));
    }

    #[test]
    fn scenarios_are_injected_with_their_shapes() {
        let ev: Vec<_> = TxnGenerator::new(small(), 2_000.0, 60_000_000).collect();
        let mut by_type: HashMap<String, usize> = HashMap::new();
        for s in &ev {
            *by_type.entry(s.label.fraud_type.clone()).or_default() += 1;
        }
        for t in ["burst", "card_test", "stolen", "geo"] {
            assert!(by_type.get(t).copied().unwrap_or(0) > 0, "no {t}");
        }
        // Each complete burst: 6–10 txns of one account within 10 s.
        let mut bursts: HashMap<i64, Vec<&Scheduled<Txn>>> = HashMap::new();
        for s in ev.iter().filter(|s| s.label.fraud_type == "burst") {
            bursts.entry(s.label.scenario_id).or_default().push(s);
        }
        let complete: Vec<_> = bursts.values().filter(|v| v.len() >= 6).collect();
        assert!(!complete.is_empty());
        for b in complete {
            assert!(b.len() <= 10);
            assert!(
                b.iter()
                    .all(|s| s.event.account_id == b[0].event.account_id)
            );
            let span = b[b.len() - 1].offset_us - b[0].offset_us;
            assert!(span < 10_000_000, "burst span {span}");
        }
        // Card testing: the small ones are <= 100 cents.
        assert!(
            ev.iter()
                .filter(|s| s.label.fraud_type == "card_test")
                .all(|s| s.event.amount_cents <= 100 || s.event.amount_cents >= 20_000)
        );
    }

    #[test]
    fn w2_generator_is_deterministic_and_injects() {
        let a: Vec<_> = TransferGenerator::new(small(), 1_000.0, 30_000_000).collect();
        let b: Vec<_> = TransferGenerator::new(small(), 1_000.0, 30_000_000).collect();
        assert_eq!(a, b);
        assert!(a.iter().any(|s| s.label.fraud_type == "structuring"));
        assert!(a.iter().any(|s| s.label.fraud_type == "fan_in"));
        assert!(
            a.iter()
                .filter(|s| s.label.fraud_type == "structuring")
                .all(|s| (900_000..1_000_000).contains(&s.event.amount_cents))
        );
    }

    #[test]
    fn history_has_no_fraud() {
        let h = history(&small());
        assert_eq!(h.len(), 5_000);
        assert!(h.iter().all(|s| !s.label.is_fraud));
    }

    #[test]
    fn power_law_is_long_tailed() {
        let n = 1_000_000;
        assert_eq!(power_law_rank(0.0, n, 1.1), 0);
        assert!(power_law_rank(0.999_999, n, 1.1) > 100_000);
        let mut low = 0;
        for i in 0..10_000 {
            if power_law_rank((i as f64 + 0.5) / 10_000.0, n, 1.1) < 1_000 {
                low += 1;
            }
        }
        assert!(low > 3_000, "top 0.1 % of accounts get {low} / 10000");
    }
}
