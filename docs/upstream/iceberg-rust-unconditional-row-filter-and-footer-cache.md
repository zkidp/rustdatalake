# 上游问题 #3：`ArrowReader` 无条件启用 Parquet `RowFilter`（S3 范围读翻倍）且缺少 Parquet footer 缓存

> **开发者说明**
> - **上游仓库：** `apache/iceberg-rust`
> - **提交入口：** 新建 issue：[https://github.com/apache/iceberg-rust/issues/new](https://github.com/apache/iceberg-rust/issues/new)
> - **查重结论：** **草稿就绪（无重复 issue，`v0.11.0` 与 `main` 均仍存在）**。
>   - 已检查最新正式版 `v0.11.0`（`20eb0fed`）与 `main`（`ea17ba2d`，2026-12-05）：`ArrowReaderOptions`（`crates/iceberg/src/arrow/reader/options.rs`）仅有 `row_group_filtering_enabled`、`row_selection_enabled`、`bloom_filter_enabled`，无关闭 `RowFilter` 的开关；`pipeline.rs` 仍对所有带谓词的任务无条件调用 `with_row_filter(row_filter)`；`open_parquet_file` 仍每次重新拉取 footer 且无元数据缓存接口。
>   - 相关但不重复的开放议题（已在正文明确区分）：
>     - [#3613](https://github.com/apache/iceberg-rust/issues/3613) 仅讨论在统计信息证明“整组 100% 匹配”时跳过 `RowFilter`，不能解决未排序列/低选择率列（如 TPC-H Q01/Q06 `l_shipdate`）每个行组触发两次同步 S3 Range-GET 的问题；
>     - [#2172](https://github.com/apache/iceberg-rust/issues/2172) Item 5（PR [#2100](https://github.com/apache/iceberg-rust/pull/2100) 已关闭未合并）仅讨论单次 `read()` 内同文件分片的 footer 缓存，未提供跨扫描复用的可插拔 footer 缓存；
>     - [#2363](https://github.com/apache/iceberg-rust/issues/2363) / [apache/datafusion-iceberg#150](https://github.com/apache/datafusion-iceberg/issues/150) 关注避免 DataFusion 重复执行 CPU 侧 `FilterExec`，不解决 S3 范围读请求翻倍。
> - **建议提交的形式：** 新 issue（标签建议：`enhancement`, `performance`, `arrow`）。
> - **开发者注意事项：** 提交前请确认草稿中的 TPC-H SF1 数据与自身预期一致；无需附带 rustdatalake 内部脚本，正文中的独立 Rust 复现片段可直接说明行为。

---

## Title

`[iceberg] perf(reader): make Parquet RowFilter configurable in ArrowReaderOptions (avoids 2x S3 range GETs per row group) and support optional footer caching`

## Issue Body

### Summary

In `iceberg 0.11.0` and current `main` (`ea17ba2d`), `ArrowReader` unconditionally attaches a `parquet-rs` `RowFilter` whenever a `FileScanTask` carries a predicate, and re-fetches Parquet footers on every scan with no optional metadata cache. On unsorted or low-selectivity filter columns over S3-compatible object storage (such as TPC-H Q01 and Q06 on `lineitem.l_shipdate`), `RowFilter` doubles synchronous S3 HTTP 206 range-GET round-trips per row group and makes direct `TableScan::to_arrow()` scans **1.62x–2.00x slower** than scanning the exact same columns without a predicate.

### Environment

- **Component version:** Verified empirically on `iceberg = "0.11.0"` (latest published release, commit `20eb0feddac8f40bb9e9108a0744b7f356d69480`, `parquet = "58.4.2"`).
- **Upstream `main` status:** Confirmed still present by source inspection at commit `ea17ba2d5e45b744b7ab9726bd5f6655ad285161` (2026-12-05): `ArrowReaderOptions` has no `row_filter_enabled` toggle, `FileScanTaskReader::process` still unconditionally installs `RowFilter`, and `ArrowReader::open_parquet_file` has no pluggable footer metadata cache.
- **Platform:** Linux x86_64 (4-core Intel N100, Ubuntu 22.04), local S3-compatible object store over HTTP/1.1 keep-alive.

### Related Issues (and how this differs)

- **#3613** proposes skipping `RowFilter` when row-group statistics prove *every* row matches. That helps fully-matching row groups, but does **not** help unsorted/uniform columns where every row group spans the query bounds (e.g., TPC-H `lineitem.l_shipdate` in Q01/Q06, where 0 row groups are pruned and 0 row groups are proven all-matching).
- **#2363 / apache/datafusion-iceberg#150** address eliminating the redundant DataFusion `FilterExec` above `IcebergTableScan`, which saves CPU evaluation but does **not** avoid the 2x S3 range-GET round-trips caused inside `parquet-rs` `RowFilter`.
- **#2172 (Item 5) / closed PR #2100** discussed intra-`read()` footer caching across splits of the same file, whereas query engines executing repeated analytical queries over immutable Iceberg data files also benefit from a pluggable cross-scan Parquet footer cache (matching DataFusion's `FileMetadataCache`).

### Minimal Reproduction

The snippet below benchmarks direct `Table::scan()` with and without a predicate on a Parquet-backed Iceberg table over S3 (API shown for `iceberg 0.11.0`; on `main`, pass `ArrowReaderOptions::default()` to `to_arrow`):

```rust
use std::time::Instant;
use futures::TryStreamExt;
use iceberg::{expr::Reference, spec::Datum, table::Table};

async fn bench_scan(table: &Table, with_pred: bool) -> iceberg::Result<(f64, usize)> {
    let cols = ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"];
    let pred = Reference::new("l_shipdate")
        .greater_than_or_equal_to(Datum::date(8766)) // 1994-01-01
        .and(Reference::new("l_shipdate").less_than(Datum::date(9131))) // 1995-01-01
        .and(
            Reference::new("l_discount")
                .greater_than_or_equal_to(Datum::decimal_from_str("0.05")?),
        )
        .and(
            Reference::new("l_discount")
                .less_than_or_equal_to(Datum::decimal_from_str("0.07")?),
        )
        .and(Reference::new("l_quantity").less_than(Datum::decimal_from_str("24.00")?));

    let t0 = Instant::now();
    let mut builder = table.scan().select(cols);
    if with_pred {
        builder = builder.with_filter(pred);
    }
    let mut stream = builder.build()?.to_arrow().await?;
    let mut rows = 0usize;
    while let Some(batch) = stream.try_next().await? {
        rows += batch.num_rows();
    }
    Ok((t0.elapsed().as_secs_f64() * 1_000.0, rows))
}
```

### Expected Behavior

1. Callers (especially query engines like DataFusion that already run vectorized `FilterExec`, or workloads with unsorted/low-selectivity filter columns over high-latency object storage) should be able to keep Iceberg manifest pruning and Parquet row-group min/max pruning enabled while **opting out of two-phase Parquet `RowFilter` fetches** via `ArrowReaderOptions`.
2. Callers should be able to plug in an optional Parquet footer metadata cache keyed by immutable `(file_path, file_size)` (and page-index presence) so repeated scans of the same immutable Iceberg data files do not re-fetch `512 KiB+` footers on every query.

### Actual Behavior

1. Even when row-group pruning keeps every row group and the query engine already runs its own `FilterExec` (as `iceberg-datafusion` currently does via `TableProviderFilterPushDown::Inexact`), `ArrowReader` forces `parquet-rs` into two sequential `get_byte_ranges()` HTTP round-trips per row group:
   - Round-trip 1: fetch filter column(s) for the row group and evaluate the predicate;
   - Round-trip 2: fetch the remaining projected columns for the same row group.
   On unsorted columns, nearly every row group has matching rows, so both round-trips execute on every row group, doubling HTTP GET latency and server CPU.
2. `ArrowReader::open_parquet_file` re-fetches the Parquet footer (`512 KiB` prefetch, plus a second full-footer GET if footer > `512 KiB`) on every scan.

### Empirical Evidence

Measured on TPC-H SF1 `lineitem` (6,001,215 rows, 2 Parquet files on local S3-compatible storage, `--release`, 1 cold + 3 warm median):

#### 1. Direct `Table::scan().select(["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"])` micro-benchmark

| Row Group Layout | Variant | Warm Median (ms) | Rows |
| --- | --- | ---: | ---: |
| 733 RGs (8,192 rows/RG) | `batch=1024, no_pred` | `2,867.4` | 6,001,215 |
| 733 RGs (8,192 rows/RG) | `batch=1024, q6_pred (RowFilter)` | **`5,743.2` (2.00x slower)** | 114,160 |
| 6 RGs (1,048,576 rows/RG) | `batch=1024, no_pred` | `670.8` | 6,001,215 |
| 6 RGs (1,048,576 rows/RG) | `batch=1024, q6_pred (RowFilter)` | **`1,088.7` (1.62x slower)** | 114,160 |

#### 2. Wire-level HTTP GET count to S3 for a single TPC-H Q06 query (via transparent HTTP/1.1 counting proxy)

| Reader | Row Group Layout | Parquet GETs | Parquet Bytes (MiB) | Notes |
| --- | --- | ---: | ---: | --- |
| DataFusion `ListingTable` (`object_store`, no `RowFilter`, cached footer) | 733 RGs | **733** | 50.65 | 1 coalesced GET/RG |
| `iceberg-datafusion` + `ArrowReader` (mandatory `RowFilter`, no footer cache) | 733 RGs | **1,471** | 48.90 | 2 GETs/RG + footer GETs |
| DataFusion `ListingTable` | 6 RGs | **6** | 39.33 | 1 coalesced GET/RG |
| `iceberg-datafusion` + `ArrowReader` | 6 RGs | **14** | 36.36 | 2 GETs/RG + 2 footer GETs |
| Custom `ParallelIcebergScanExec` (same `FileIO`, no `RowFilter`, footer cache) | 47 RGs (131K/RG) | **47** | 48.19 | 1 GET/RG, 0 footer re-fetch |
| `iceberg-datafusion` + `ArrowReader` | 47 RGs (131K/RG) | **96** | 45.21 | 2 GETs/RG + 2 footer GETs |

### Suspected Root Cause (Pinned Source Links)

1. **Unconditional `RowFilter` attachment:**
   - `v0.11.0`: [`crates/iceberg/src/arrow/reader/pipeline.rs#L604-L610`](https://github.com/apache/iceberg-rust/blob/20eb0feddac8f40bb9e9108a0744b7f356d69480/crates/iceberg/src/arrow/reader/pipeline.rs#L604-L610)
   - `main` (`ea17ba2d`): [`crates/iceberg/src/arrow/reader/pipeline.rs#L578-L585`](https://github.com/apache/iceberg-rust/blob/ea17ba2d5e45b744b7ab9726bd5f6655ad285161/crates/iceberg/src/arrow/reader/pipeline.rs#L578-L585)
   - `ArrowReaderOptions` (`ea17ba2d`): [`crates/iceberg/src/arrow/reader/options.rs#L48-L65`](https://github.com/apache/iceberg-rust/blob/ea17ba2d5e45b744b7ab9726bd5f6655ad285161/crates/iceberg/src/arrow/reader/options.rs#L48-L65) — exposes `row_group_filtering_enabled`, `row_selection_enabled`, and `bloom_filter_enabled`, but has no `row_filter_enabled` option.
2. **Un-cached Parquet footer reads on every open:**
   - `v0.11.0`: [`crates/iceberg/src/arrow/reader/pipeline.rs#L700`](https://github.com/apache/iceberg-rust/blob/20eb0feddac8f40bb9e9108a0744b7f356d69480/crates/iceberg/src/arrow/reader/pipeline.rs#L700)
   - `main` (`ea17ba2d`): [`crates/iceberg/src/arrow/reader/pipeline.rs#L841`](https://github.com/apache/iceberg-rust/blob/ea17ba2d5e45b744b7ab9726bd5f6655ad285161/crates/iceberg/src/arrow/reader/pipeline.rs#L841) (`ArrowReader::open_parquet_file`).

### Suggested Fix

1. Add `row_filter_enabled: bool` (default `true` to preserve backward compatibility) to `ArrowReaderOptions` / `ArrowReaderOptionsBuilder`, decoupled from `row_group_filtering_enabled`. Guard `ArrowReader::get_row_filter` + `.with_row_filter(row_filter)` in `FileScanTaskReader::process` behind `self.row_filter_enabled` (note: keep delete-file filtering unaffected, or only skip the user predicate `RowFilter`). This lets callers such as `datafusion-iceberg` disable two-phase `RowFilter` when DataFusion's `FilterExec` is already present, while keeping manifest pruning and Parquet row-group min/max pruning intact.
2. Add an optional pluggable Parquet footer metadata cache trait (or reuse `ObjectCache` / a cache hook on `ArrowReaderBuilder`) keyed by `(file_path, file_size_in_bytes, load_page_index) -> Arc<ArrowReaderMetadata>` so repeated scans of immutable Iceberg Parquet files avoid redundant S3 footer GETs.
