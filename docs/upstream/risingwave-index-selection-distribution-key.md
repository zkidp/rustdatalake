# Draft Upstream Issue — `risingwavelabs/risingwave`

> **Status:** Submitted 2026-12-11 as [risingwavelabs/risingwave#28380](https://github.com/risingwavelabs/risingwave/issues/28380). Before posting, the minimal reproduction was re-run on a fresh `risingwave single_node` v3.1.2 container and the Actual Behavior section was replaced with that verified output.
> **Duplicate check (2026-12-10):** Searched `risingwavelabs/risingwave` issues/PRs for `IndexSelectionRule`, `index selection distribution`, `index distributed by`, and `index distribution_key`. Found [#27127](https://github.com/risingwavelabs/risingwave/issues/27127) (scan-level index selection ignoring `required_order`), [#19321](https://github.com/risingwavelabs/risingwave/issues/19321) (`ORDER BY` as MV distribution key), and [#5645](https://github.com/risingwavelabs/risingwave/issues/5645) (closed RFC adding `DISTRIBUTED BY` for indexes), none of which cover `IndexSelectionRule` ignoring an index's narrower distribution key (single-vnode pruning) when the primary table and covering index share the same order-key prefix. Confirmed still present on `main` (`9fc243803f06681b4d3ade859067512df6fe91de`).

---

## Title

`optimizer: IndexSelectionRule ignores covering index with narrower distribution key (single-vnode pruning)`

## Summary

When a materialized view has primary key and distribution key `(a, b)` (e.g., from `GROUP BY a, b`), a range query `WHERE a = $1 AND b >= $2 AND b <= $3` fans out across all vnodes (`SomeShard`). Creating a covering secondary index with the same order key `(a, b)` but narrower distribution key `(a)` — `CREATE INDEX idx ON mv (a) INCLUDE (b, ...)` or `CREATE INDEX idx ON mv (a, b) INCLUDE (...) DISTRIBUTED BY (a)` — enables single-vnode pruning and is ~4× faster when queried directly, yet `IndexSelectionRule` never selects it because `TableScanIoEstimator` ignores distribution-key matching and discards ties (`min_cost == primary_cost`).

## Environment

- RisingWave: `v3.1.2` (`risingwavelabs/risingwave:v3.1.2@sha256:7efe24b9006baf4b40cd9623557ebc1c344d3740b81f0b16dac7605aed082d38`), also verified in `main` (`9fc243803f06681b4d3ade859067512df6fe91de`)
- Platform: Linux x86_64 (4 vCPU Intel Xeon 2.8 GHz, 16 GB RAM, Docker Compose)

## Minimal Reproduction

```sql
CREATE TABLE events (
    account_id BIGINT,
    bucket_start BIGINT,
    cnt BIGINT
);

CREATE MATERIALIZED VIEW mv AS
SELECT account_id, bucket_start, SUM(cnt)::BIGINT AS total_cnt
FROM events
GROUP BY account_id, bucket_start;
-- DESCRIBE mv:
--   primary key      | account_id, bucket_start
--   distribution key | account_id, bucket_start

CREATE INDEX idx_acct ON mv (account_id) INCLUDE (bucket_start, total_cnt);
-- DESCRIBE idx_acct:
--   primary key      | account_id, bucket_start
--   distribution key | account_id

-- Expect BatchScan on idx_acct (single vnode), but optimizer picks mv (all vnodes):
EXPLAIN (VERBOSE)
SELECT bucket_start, total_cnt
FROM mv
WHERE account_id = 7 AND bucket_start >= 1765238400000 AND bucket_start <= 1765242000000;
```

## Expected Behavior

`IndexSelectionRule` prefers `idx_acct` over `mv` for `WHERE account_id = $1 AND bucket_start >= $2 AND bucket_start <= $3`, because both share the exact same order key `(account_id, bucket_start)` and covering columns, while `idx_acct` has distribution key `(account_id)` which is fully bound by `account_id = $1` (pruning the scan from all vnodes down to 1 vnode).

## Actual Behavior

`EXPLAIN (VERBOSE)` continues to scan `mv` (`distribution: SomeShard`):

```text
 BatchExchange { order: [], dist: Single }
 └─BatchScan { table: mv, columns: [mv.bucket_start, mv.total_cnt], scan_ranges: [mv.account_id = Int64(7) AND mv.bucket_start >= Int64(1765238400000) AND mv.bucket_start <= Int64(1765242000000)], distribution: SomeShard }
```

The same happens for `CREATE INDEX idx_acct_range ON mv (account_id, bucket_start) INCLUDE (total_cnt) DISTRIBUTED BY (account_id)`.

## Evidence (Warm Query Timing on Empty Table)

Measured via `psql \timing on` against `risingwavelabs/risingwave:v3.1.2` (2 compute parallelism, RustFS Hummock store, 5 warm executions each):

- Querying `mv` (distribution key `(account_id, bucket_start)`): `7.109 ms`, `6.767 ms`, `4.605 ms`, `5.529 ms` (~6.0 ms)
- Querying `idx_acct` directly (distribution key `(account_id)`): `2.433 ms`, `1.631 ms`, `1.386 ms` (~1.8 ms, ~3.3–4.3× faster)

Workaround used in our benchmark: rename the MV to `w1_bucket_mv`, create `w1_bucket_idx ON w1_bucket_mv (account_id) INCLUDE (...)`, and expose a SQL `VIEW w1_bucket AS SELECT ... FROM w1_bucket_idx`.

## Suspected Root Cause

In [`src/frontend/src/optimizer/rule/index_selection_rule.rs`](https://github.com/risingwavelabs/risingwave/blob/9fc243803f06681b4d3ade859067512df6fe91de/src/frontend/src/optimizer/rule/index_selection_rule.rs):

1. `IndexSelectionRule::estimate_table_scan_cost` (line 721) delegates to `TableScanIoEstimator::estimate` (lines 756–818), which scores a candidate scan solely by its `order_key` prefix match in `INDEX_COST_MATRIX` and `row_size`, without checking whether the predicate binds all columns of the table/index's `distribution_key` (which enables single-vnode pruning in `BatchScan`).
2. Because `mv` and `idx_acct` have identical `order_key` `(account_id, bucket_start)` and identical covering row size, `index_cost == primary_cost`.
3. In `IndexSelectionRule::apply` (lines 93–146), even though `index_cost.le(&min_cost)` temporarily assigns `final_plan = index_scan.into()`, line 142 checks `if min_cost == primary_cost { None }` and discards `final_plan`.

## Suggested Fix

In `TableScanIoEstimator::estimate` (or `IndexCost` comparison in `IndexSelectionRule::apply`), check whether all columns in `scan.table().distribution_key` have equality predicates (`Equal` / single-point `In`) in `predicate` (i.e., single-vnode lookup). Factor this into `IndexCost` (either as a tie-breaker field `dist_key_matched: bool` ordered before `cost`, or a multiplicative discount when `dist_key_matched` is true and the primary table's distribution key is not fully matched), so covering indexes designed specifically for single-shard range queries (`DISTRIBUTED BY (prefix_col)`) are chosen automatically.
