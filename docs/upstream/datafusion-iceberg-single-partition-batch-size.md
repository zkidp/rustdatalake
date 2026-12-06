# 上游问题 #2：`IcebergTableScan` 单分区输出与忽略 `SessionConfig::batch_size`

> **开发者说明**
> - **上游仓库：** `apache/datafusion-iceberg`（原位于 `apache/iceberg-rust` 的 `crates/integrations/datafusion`，已于 2026-09-17 经 [apache/iceberg-rust#3228](https://github.com/apache/iceberg-rust/pull/3228) 迁移至独立仓库）
> - **提交入口：** 无需新开 issue；如需补充子文件（行组）并行度与 TPC-H SF1 数据，可在开放的基准议题评论：[apache/datafusion-iceberg#156](https://github.com/apache/datafusion-iceberg/issues/156)
> - **查重结论：** **上游已修复（未发布）**。
>   - `iceberg-datafusion` 最新已发布 crate 仍为 `0.11.0`（2026-11-03，问题仍存在）。
>   - 在迁移后的新仓库 `apache/datafusion-iceberg` `main`（`40175792`）上，两项问题均已合并修复（计划随 `0.12.0` 发布）：
>     1. **多分区并行扫描：** [apache/datafusion-iceberg#127](https://github.com/apache/datafusion-iceberg/pull/127)（2026-12-02 合并，关闭 [#84](https://github.com/apache/datafusion-iceberg/issues/84)）使懒规划扫描按 `target_partitions` 输出多分区，经共享无界 Flume 队列分发 `FileScanTask`。（原 `apache/iceberg-rust#2220` 仍挂在旧仓库未关闭；PR #2298/#2671 已关闭。）
>     2. **传递 `batch_size`：** [apache/datafusion-iceberg#142](https://github.com/apache/datafusion-iceberg/pull/142)（2026-12-03 合并）将 `datafusion.execution.batch_size` 等会话配置映射至 `iceberg::arrow::ArrowReaderOptions`。
> - **建议提交的形式：** 不提交新 issue；可选在 [apache/datafusion-iceberg#156](https://github.com/apache/datafusion-iceberg/issues/156) 下补充一条评论，反馈文件级并行在“少文件多行组”（如 TPC-H SF1 `lineitem` 仅 2 个文件、47 个行组）场景下的剩余子文件并行度缺口。
> - **开发者注意事项：** 待 `apache/datafusion-iceberg` 发布 `0.12.0`（及配套 `iceberg 0.12.0`）后，可评估是否升级 `versions.lock` 并简化 `rdl-sql` 中的 `ParallelIcebergScanExec`。

---

## Optional Comment Draft for `apache/datafusion-iceberg#156`

Posting target: `https://github.com/apache/datafusion-iceberg/issues/156`

```markdown
Sharing some TPC-H SF1 measurements comparing `iceberg-datafusion 0.11.0` against DataFusion's native Parquet `ListingTable` over local S3-compatible storage (4-core Intel N100, Ubuntu 22.04, DataFusion 54.2.0, identical Parquet files):

### What we measured on `0.11.0`

1. **Single-partition scan (`UnknownPartitioning(1)`)**: In `0.11.0` ([`scan.rs#L106-L139`](https://github.com/apache/iceberg-rust/blob/20eb0feddac8f40bb9e9108a0744b7f356d69480/crates/integrations/datafusion/src/physical_plan/scan.rs#L106-L139)), DataFusion had to insert `RepartitionExec: partitioning=RoundRobinBatch(N), input_partitions=1` above `IcebergTableScan`. Comparing 4-partition native `ListingTable` against 1-partition `ListingTable` on the exact same files showed a **1.60x–2.21x** slowdown across Q01/Q03/Q06/Q09/Q18/Q21 solely from losing scan parallelism.
2. **Remaining sub-file parallelism gap even after file-level partitioning (#127)**: Great to see #127 (lazy multi-partition file distribution) and #142 (`batch_size` forwarding) already landed on `main`! One case worth tracking in the TPC-H benchmark suite here is **few large files with many row groups**: e.g., at TPC-H SF1 with 128 MiB target file size and 131,072 rows/row-group, `lineitem` has only **2 Parquet files** (127 MiB + 46 MiB) containing **47 row groups** (34 + 13).
   - File-level task distribution caps scan parallelism at 2 partitions on 4-core or 8-core hosts (leaving 50%–75% of cores idle during scan-heavy queries like Q01/Q06).
   - Distributing **row groups** across `target_partitions` (splitting tasks by byte range / row group, matching DataFusion's native `ParquetSource` and tracking `apache/iceberg-rust#128`) plus skipping two-phase `RowFilter` and caching Parquet footers cut our 6-query TPC-H SF1 sum (Q01/Q03/Q06/Q09/Q18/Q21) on the same 131K-row-group files from **12,027.7 ms** (`iceberg-datafusion 0.11.0`) down to **6,226.2 ms** (**1.93x** faster, 100% exact results across all 22 TPC-H queries).

When building the TPC-H vs native Parquet benchmark in this repo, including a few-large-files table layout (like SF1 `lineitem` = 2 files) will make the file-level vs row-group-level parallelism difference immediately visible.
```
