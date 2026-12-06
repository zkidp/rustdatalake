# 上游问题 #1：开启 `with_row_selection_enabled(true)` 时 `Date` + `Decimal128` 谓词返回 0 行（错误结果）及 `Decimal128` 谓词下推缺失

> **开发者说明**
> - **上游仓库：** `apache/iceberg-rust`（核心读取器 0 行缺陷）；`apache/datafusion-iceberg`（`expr_to_predicate` 丢弃 `Decimal128` 过滤条件）
> - **提交入口：** 无需新开 issue；可选在以下两个上游入口补充评论：
>   - `0.11.x` 补丁回移询问：[https://github.com/apache/iceberg-rust/issues/3264](https://github.com/apache/iceberg-rust/issues/3264)
>   - `Decimal128` 下推支持：[https://github.com/apache/datafusion-iceberg/pull/173](https://github.com/apache/datafusion-iceberg/pull/173)（对应开放议题 [#73](https://github.com/apache/datafusion-iceberg/issues/73)）
> - **查重与实测结论：** **上游已修复（未发布）**（针对最优先的 0 行错误结果缺陷）；子问题 `Decimal128` 谓词下推已有开放议题与修复 PR。
>   1. **0 行错误结果（`apache/iceberg-rust`）：**
>      - 最新已发布版本 **`iceberg 0.11.0`**（`20eb0fed`，2026-11-03 从 `0.11.x` 分支发布）**仍然存在该错误结果缺陷**；原因：`PageIndexEvaluator` 将 `INT32`/`INT64` 列（TPC-H `Decimal(15, 2)` 在 Parquet 中以 `INT64` 编码）的 page bounds 构造为 `PrimitiveLiteral::Int`/`Long`，而查询 `Datum` 为 `PrimitiveLiteral::Int128`，导致 `Datum::partial_cmp` 返回 `None`，不等式谓词将所有匹配页错误裁剪掉。
>      - 该问题已由 **[apache/iceberg-rust#3264](https://github.com/apache/iceberg-rust/issues/3264)** 报告，并在 `main` 上由 **[PR #3314](https://github.com/apache/iceberg-rust/pull/3314)**（2026-10-02 合并，`ffa864bf`）及后续 **[PR #3328](https://github.com/apache/iceberg-rust/pull/3328)**（`FIXED_LEN_BYTE_ARRAY` 高精度 decimal，2026-10-09 合并，`3c952e17`）修复。由于 `0.11.x` 分支未 cherry-pick `#3314`，该修复尚未随正式版发布。
>      - 独立最小复现代码位于 [`repro/iceberg-row-selection-zero-rows/`](repro/iceberg-row-selection-zero-rows/)，已在 `0.11.0` 与 `main`（`ea17ba2d`）上实测对比确认：
>        - `iceberg 0.11.0`：`row_selection=false => 1 rows`，**`row_selection=true => 0 rows`（静默返回错误结果）**；
>        - `iceberg main (ea17ba2d)`：`row_selection=false => 1 rows`，**`row_selection=true => 1 rows`（已修复）**。
>   2. **`expr_to_predicate` 丢弃 `Decimal128` 过滤条件（`apache/datafusion-iceberg`）：**
>      - `iceberg-datafusion` 已迁移至 `apache/datafusion-iceberg`。该问题已有开放议题 **[apache/datafusion-iceberg#73](https://github.com/apache/datafusion-iceberg/issues/73)**（`Support Decimal128 literals in predicate pushdown`）和活跃修复 **[PR #173](https://github.com/apache/datafusion-iceberg/pull/173)**（2026-12-06 提交，正文直接以 TPC-H Q6 `l_discount`/`l_quantity` 为例）。
> - **建议提交的形式：** 不新开 issue；可选在 `apache/iceberg-rust#3264` 询问是否向 `0.11.x` 回移 PR #3314（因为 `0.11.0` 是当前 crates.io 最新版且存在静默错误结果），以及在 `apache/datafusion-iceberg#173` 下留简短 +1 评论。
> - **开发者注意事项：** 在上游发布包含 `#3314` 的新版本前，本项目 `rdl-sql` 中务必继续保持禁用 `with_row_selection_enabled(true)`。

---

## Verification Evidence (`0.11.0` vs `main` `ea17ba2d`)

Standalone Cargo repro crate: [`repro/iceberg-row-selection-zero-rows/`](repro/iceberg-row-selection-zero-rows/) (uses `MemoryCatalog` + `LocalFsStorageFactory`, zero external services or Docker required).

- **Latest published crate `iceberg = "0.11.0"`** ([`v0.11.0`](https://github.com/apache/iceberg-rust/tree/20eb0feddac8f40bb9e9108a0744b7f356d69480), `page_index_evaluator.rs#L270-L292`):
  ```text
  iceberg 0.11.0 | row_selection=false => 1 rows
  iceberg 0.11.0 | row_selection=true => 0 rows
  ```
- **Upstream `main`** ([`ea17ba2d`](https://github.com/apache/iceberg-rust/commit/ea17ba2d5e45b744b7ab9726bd5f6655ad285161), includes [#3314](https://github.com/apache/iceberg-rust/pull/3314) & [#3328](https://github.com/apache/iceberg-rust/pull/3328)):
  ```text
  iceberg main (ea17ba2d) | row_selection=false => 1 rows
  iceberg main (ea17ba2d) | row_selection=true => 1 rows
  ```
- **TPC-H SF1 `lineitem` observation on `0.11.0`:**
  - `with_row_selection_enabled(false)`: `114,160` rows (exact match to TPC-H Q06 reference).
  - `with_row_selection_enabled(true)`: **`0` rows** (silent wrong result on both 8,192-row and 1,048,576-row row-group layouts).

---

## Optional Comment Draft A: Backport Inquiry on `apache/iceberg-rust#3264`

Posting target: `https://github.com/apache/iceberg-rust/issues/3264`

```markdown
Sharing a quick note for users of the latest published release `iceberg = "0.11.0"` (`20eb0fed`, released 2026-11-03 from `0.11.x`):

We hit this silent wrong-result bug on `0.11.0` with TPC-H Q06 predicates on `Decimal(15, 2)` columns (`l_discount`, `l_quantity`):
- On `iceberg 0.11.0`, `with_row_selection_enabled(false)` returns all `114,160` matching rows (`1` row in a minimal 2-row repro), whereas `with_row_selection_enabled(true)` silently returns **`0` rows** because `0.11.x` does not include #3314 ([`page_index_evaluator.rs#L270-L292`](https://github.com/apache/iceberg-rust/blob/20eb0feddac8f40bb9e9108a0744b7f356d69480/crates/iceberg/src/expr/visitors/page_index_evaluator.rs#L270-L292)).
- Verified against `main` (`ea17ba2d`), where #3314 fixes it cleanly (`row_selection=false => 1 rows`, `row_selection=true => 1 rows`).

Since `0.11.0` is currently the latest release on crates.io and this produces silent wrong results (0 rows) when page-index row selection is enabled on `Decimal` predicates, is there any plan to cherry-pick #3314 (and #3328) into a `0.11.1` patch release, or will it ship in `0.12.0`?
```

---

## Optional Comment Draft B: Supporting Note on `apache/datafusion-iceberg#173`

Posting target: `https://github.com/apache/datafusion-iceberg/pull/173` (issue [#73](https://github.com/apache/datafusion-iceberg/issues/73))

```markdown
+1 — we observed this exact gap in `iceberg-datafusion 0.11.0` on TPC-H Q06 (`EXPLAIN ANALYZE` showed only `l_shipdate >= 1994-01-01 AND l_shipdate < 1995-01-01` pushed into `IcebergTableScan`, while the three `Decimal(15, 2)` predicates on `l_discount` and `l_quantity` were dropped by `scalar_value_to_datum` at [`expr_to_predicate.rs#L413-L435`](https://github.com/apache/iceberg-rust/blob/20eb0feddac8f40bb9e9108a0744b7f356d69480/crates/integrations/datafusion/src/physical_plan/expr_to_predicate.rs#L413-L435)).

One caveat worth keeping in mind: enabling Decimal pushdown together with page-index row selection (`enable_page_index` / `with_row_selection_enabled(true)`) depends on `apache/iceberg-rust#3314` (already on `iceberg-rust` `main`, not in `0.11.0`) — great that `datafusion-iceberg` pins a post-#3314 `iceberg-rust` revision!
```
