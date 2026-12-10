# 上游问题：DataFusion hash join 不能落盘，银行负载 SF10 在有界内存池下失败

> **开发者说明**
> - **上游仓库：** `apache/datafusion`
> - **提交入口：** 在史诗 [apache/datafusion#24768](https://github.com/apache/datafusion/issues/24768)（`[EPIC] Spilling Hash Join — run any join in a bounded memory budget`）下评论。
> - **状态（T38，2026-12-10）：** **不提交。** T38 查明 T29 的失败主要是本项目自己的缺陷：`ParallelIcebergScanExec` 不报告统计信息，DataFusion 把事实表放到了 hash join 的构建侧（P12 在 5,843 万行上建 4–5 GB 的哈希表，探测侧只有 120–450 行）。补上行数、字节数和列 min/max 后，P2、P9、P12 在 SF10 的 8 GiB 容器内全部跑完，最大的构建侧是 407 MB，不需要落盘。下面的评论草稿把我们自己的问题当成了上游数据点，**不能提交**，只保留作记录。详见 `docs/reports/T38.md`。
> - **T38 顺带确认的上游问题（都已有 issue，不新起草）：** 内存池用满时查询永久卡住、CPU 0%，与 [apache/datafusion#24883](https://github.com/apache/datafusion/issues/24883) 一致，修复 [#24891](https://github.com/apache/datafusion/pull/24891) 在 56.0.0（54.2.0、55.x 没有）；sort-merge join 4 分区下 `Too many open files`，很可能是 [#22848](https://github.com/apache/datafusion/issues/22848)（55.0.0 起可选 `datafusion.runtime.max_spill_merge_fan_in`）。
> - **原查重结论（T29）：** 草稿就绪（评论）。上游已有史诗跟踪这个问题，并附设计文档（计划提供默认关闭的 `enable_hash_join_spilling`）。截至 2026-12-09，该史诗仍开放，DataFusion 54.2.0 的 `HashJoinExec` 仍不能落盘，所以不新开 issue，只补充一个真实负载的数据点。
> - **来源任务：** T29 第 2 阶段（本机 SF10），结果见 `docs/reports/T29.md` 的“本机 SF10”一节。
> - **补充价值：**
>   1. 史诗正文用的是合成的两表关联。这里补充一个多关联批量作业，在同一份数据、同一个 8 GiB 容器内的三种失败表现：不设内存池时被 cgroup 杀掉；设 `FairSpillPool` 时报 `ResourcesExhausted`；设内存池时偶尔卡到超时。
>   2. 设内存池后偶尔卡到超时而不是立即报错，这一点可能需要上游单独确认。
> - **注意：** 提交前先看史诗及其子 PR 的最新进展。如果 `enable_hash_join_spilling` 已经发布，先在新版本上复测，再评论。

---

## Comment Draft for `apache/datafusion#24768`（已撤下，不提交）

```markdown
Adding a data point from a multi-join batch workload (synthetic bank general ledger, one "daily P&L" job of 12 SQL statements), in case it helps prioritise or validate the design.

**Environment:** DataFusion 54.2.0 (via iceberg-datafusion 0.11.0, Parquet on S3-compatible storage), one container limited to 2.5 CPUs / 8 GiB (`docker run --cpus 2.50 --memory 8192m --memory-swap 8192m`), `target_partitions=2`, 4-core Intel N100 host, Ubuntu 22.04. Planner defaults (`prefer_hash_join=true`); every join was planned as `HashJoinExec(mode=Partitioned)`.

**Data (scale 10):** `account_balance` 284,981,100 rows (30 days × ~9.5M accounts, 2.38 GB Parquet), `account` 10,000,000 rows, `gl_entry` 58,430,287 rows; 353.6M rows / 3.16 GB Parquet in total. Amounts are `DECIMAL(18,2)`.

**Same data, same container, three outcomes:**

| configuration | statements that fail | how they fail |
| --- | --- | --- |
| no memory pool (default `RuntimeEnv`) | 2 of 12: a large-to-large join (`account_balance ⋈ account ⋈ ftp_rate`), and a YTD aggregation over `gl_entry ⋈ fx_rate` with an `IN (...)` semi join | the container is OOM-killed by the cgroup (`docker events`: `oom`, then `die exitCode=137`), in 14 of 14 attempts on each of two storage backends |
| `FairSpillPool(0.6 × 8 GiB = 4.8 GB)` + spill directory | 3 of 12: the same two, plus a `FULL OUTER JOIN` that succeeds without a pool | `Resources exhausted: Failed to allocate additional 140.2 KB for HashJoinInput[1] with 2.4 GB already allocated for this reservation - 138.7 KB remain available for the total memory pool: fair(pool_size: 4.8 GB)`; the other two report `HashJoinInput[1] with 200.7 MB` / `522.7 MB already allocated` |
| same pool, repeated | — | in 3 of 21 failing attempts the statement did **not** fail fast; it ran until our 600 s timeout instead of returning `ResourcesExhausted` (the other 18 failed after 4–10 s) |

No sort or aggregate operator spilled (`spill_count=0` everywhere); every pool error was raised by `HashJoinInput`. All 12 statements succeed at scale 1, where peak memory is about 3 GiB. In the same 8 GiB budget, Spark 4.1 completes all 12 statements at scale 10 (it picks broadcast/sort-merge joins and spills).

Two observations that may be useful:
1. A bounded pool turns "process killed" into a clean error, which is better. But a `FULL OUTER JOIN` that completes without a pool fails with one, so until hash join can spill, the pool costs us a statement that otherwise works. The epic's "zero change for joins that fit" goal matters here.
2. The occasional hang-until-timeout under `FairSpillPool` (instead of `ResourcesExhausted`) may be a separate issue, possibly one partition erroring while the other keeps waiting. We have not isolated it yet and can share plans/logs if useful.

We have not tried `prefer_hash_join=false`: this benchmark keeps planner defaults on purpose.
```

## 复现材料（内部）

- 结果目录：`rdl-dev:~/work/rustdatalake-T29/results/local/t29-sf10/`。
  - `raw/r-spill-sf10-*.event.jsonl`：完整错误文本。
  - `docker-events.log`：`oom` 和 `die exitCode=137` 事件。
- 命令：`rdl seed bank-sf10`；在锁内运行 `rdl bench all --workload bank --profile local --scale 10`。
- 尚未做不依赖本项目的最小复现。如需提供给上游：导出 `account_balance` 和 `account` 的 Parquet 文件，在 `datafusion-cli` 中用 `--memory-limit 4.8G` 执行 P9 的 FTP 子查询。
