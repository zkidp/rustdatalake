use std::fmt;

use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
use rdl_loader::Scale;
use serde::Serialize;

use crate::workload::Workload;

/// Benchmark stack selector.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum StackKind {
    R,
    M,
    J,
}

impl StackKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::R => "r",
            Self::M => "m",
            Self::J => "j",
        }
    }
}

impl fmt::Display for StackKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Configuration variant for a stack (`default` for R/M/J, `tuned` for J, and for the bank
/// workload `spill` for R: a bounded DataFusion memory pool with a spill directory, and `joins`
/// for R: the `[bank.joins]` session options chosen by T38).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum StackConfig {
    Default,
    Tuned,
    Spill,
    Joins,
}

impl StackConfig {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Tuned => "tuned",
            Self::Spill => "spill",
            Self::Joins => "joins",
        }
    }
}

impl fmt::Display for StackConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// CLI stack selection (`r | j | m | all`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StackSelection {
    R,
    J,
    M,
    All,
}

impl StackSelection {
    /// Targets for a workload: the bank workload adds `r/spill` and `r/joins` wherever R is
    /// selected.
    pub fn targets_for(self, workload: Workload) -> Vec<StackTarget> {
        let mut targets = self.targets();
        if workload == Workload::Bank && matches!(self, Self::R | Self::All) {
            targets.insert(1, StackTarget::new(StackKind::R, StackConfig::Spill));
            targets.insert(2, StackTarget::new(StackKind::R, StackConfig::Joins));
        }
        targets
    }

    /// Expand a selection into canonical `(stack, config)` targets before shuffling.
    pub fn targets(self) -> Vec<StackTarget> {
        match self {
            Self::R => vec![StackTarget::new(StackKind::R, StackConfig::Default)],
            Self::M => vec![StackTarget::new(StackKind::M, StackConfig::Default)],
            Self::J => vec![
                StackTarget::new(StackKind::J, StackConfig::Default),
                StackTarget::new(StackKind::J, StackConfig::Tuned),
            ],
            Self::All => vec![
                StackTarget::new(StackKind::R, StackConfig::Default),
                StackTarget::new(StackKind::M, StackConfig::Default),
                StackTarget::new(StackKind::J, StackConfig::Default),
                StackTarget::new(StackKind::J, StackConfig::Tuned),
            ],
        }
    }
}

/// One `(stack, config)` target in the benchmark matrix.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
pub struct StackTarget {
    pub stack: StackKind,
    pub config: StackConfig,
}

impl StackTarget {
    pub const fn new(stack: StackKind, config: StackConfig) -> Self {
        Self { stack, config }
    }
}

impl fmt::Display for StackTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.stack, self.config)
    }
}

/// One scheduled `(scale, stack, config)` run with deterministic per-round query order.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ScheduledRun {
    pub scale: String,
    pub stack: StackKind,
    pub config: StackConfig,
    /// `round_queries[0]` is the cold round; `round_queries[1..=warm_rounds]` are warm rounds.
    /// Each inner vector is a permutation of `1..=22`.
    pub round_queries: Vec<Vec<u8>>,
}

/// Fully deterministic benchmark execution schedule derived from a single `seed`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BenchPlan {
    pub seed: u64,
    pub runs: Vec<ScheduledRun>,
}

impl BenchPlan {
    /// Deterministically shuffle stack execution order and per-round TPC-H query order.
    pub fn generate(
        seed: u64,
        scales: &[Scale],
        selection: StackSelection,
        warm_rounds: u32,
    ) -> Self {
        Self::generate_for(seed, scales, selection, warm_rounds, Workload::Tpch)
    }

    /// Workload-aware plan. TPC-H shuffles the stack order and every round's query order;
    /// the bank job keeps P1..P12 in order (it is one sequential daily job) and only shuffles
    /// the stack order, so its RNG stream differs from TPC-H's only in the skipped shuffles.
    pub fn generate_for(
        seed: u64,
        scales: &[Scale],
        selection: StackSelection,
        warm_rounds: u32,
        workload: Workload,
    ) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let mut runs = Vec::new();
        let total_rounds = (warm_rounds as usize) + 1;

        for &scale in scales {
            let mut targets = selection.targets_for(workload);
            deterministic_shuffle(&mut targets, &mut rng);

            for target in targets {
                let mut round_queries = Vec::with_capacity(total_rounds);
                for _ in 0..total_rounds {
                    let mut queries: Vec<u8> = workload.query_ids().collect();
                    if workload == Workload::Tpch {
                        deterministic_shuffle(&mut queries, &mut rng);
                    }
                    round_queries.push(queries);
                }
                runs.push(ScheduledRun {
                    scale: scale.to_string(),
                    stack: target.stack,
                    config: target.config,
                    round_queries,
                });
            }
        }

        Self { seed, runs }
    }
}

/// Platform-independent unbiased Fisher-Yates shuffle using `ChaCha8Rng::next_u64`.
fn deterministic_shuffle<T>(slice: &mut [T], rng: &mut ChaCha8Rng) {
    let len = slice.len();
    for i in (1..len).rev() {
        let bound = (i as u64) + 1;
        let threshold = bound.wrapping_neg() % bound;
        let idx = loop {
            let r = rng.next_u64();
            if r >= threshold {
                break (r % bound) as usize;
            }
        };
        slice.swap(i, idx);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_seed_produces_identical_stack_and_query_order() {
        let plan_a =
            BenchPlan::generate(20261206, &[Scale::Sf1, Scale::Sf10], StackSelection::All, 5);
        let plan_b =
            BenchPlan::generate(20261206, &[Scale::Sf1, Scale::Sf10], StackSelection::All, 5);
        assert_eq!(plan_a, plan_b);

        // 2 scales * 4 stack targets = 8 runs; each run has 1 cold + 5 warm = 6 rounds.
        assert_eq!(plan_a.runs.len(), 8);
        for run in &plan_a.runs {
            assert_eq!(run.round_queries.len(), 6);
            for queries in &run.round_queries {
                let mut sorted = queries.clone();
                sorted.sort_unstable();
                assert_eq!(sorted, (1..=22).collect::<Vec<u8>>());
            }
        }
    }

    #[test]
    fn different_seeds_produce_different_orders() {
        let plan_a = BenchPlan::generate(1, &[Scale::Sf1], StackSelection::All, 5);
        let plan_b = BenchPlan::generate(2, &[Scale::Sf1], StackSelection::All, 5);
        assert_ne!(plan_a, plan_b);
    }

    #[test]
    fn stack_j_expands_to_both_default_and_tuned() {
        let plan = BenchPlan::generate(42, &[Scale::Sf1], StackSelection::J, 2);
        assert_eq!(plan.runs.len(), 2);
        let configs: Vec<StackConfig> = plan.runs.iter().map(|r| r.config).collect();
        assert!(configs.contains(&StackConfig::Default));
        assert!(configs.contains(&StackConfig::Tuned));
    }
}

#[cfg(test)]
mod bank_tests {
    use super::*;

    #[test]
    fn bank_plan_has_six_groups_and_fixed_job_order() {
        let plan = BenchPlan::generate_for(
            20261206,
            &[Scale::Sf1],
            StackSelection::All,
            5,
            Workload::Bank,
        );
        let mut groups: Vec<String> = plan
            .runs
            .iter()
            .map(|r| format!("{}/{}", r.stack, r.config))
            .collect();
        groups.sort();
        assert_eq!(
            groups,
            [
                "j/default",
                "j/tuned",
                "m/default",
                "r/default",
                "r/joins",
                "r/spill"
            ]
        );
        for run in &plan.runs {
            assert_eq!(run.round_queries.len(), 6);
            assert!(
                run.round_queries
                    .iter()
                    .all(|q| *q == (1..=12).collect::<Vec<u8>>())
            );
        }
        // TPC-H plans are unchanged by the workload parameter.
        assert_eq!(
            BenchPlan::generate(7, &[Scale::Sf1], StackSelection::All, 2),
            BenchPlan::generate_for(7, &[Scale::Sf1], StackSelection::All, 2, Workload::Tpch)
        );
        assert_eq!(StackSelection::R.targets_for(Workload::Bank).len(), 3);
        assert_eq!(StackSelection::M.targets_for(Workload::Bank).len(), 1);
    }
}
