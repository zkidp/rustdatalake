# T38 银行批量 SF10：让 DataFusion 在 8 GiB 内跑完全部关联

- **里程碑：** M9 行业场景基准
- **前置：** T29（#32、#33 已合并）
- **机器：** `rdl-dev`（T29 的 SF10 原始结果和 J 栈结果都在这台机器上）
- **可改动的范围：**
  - `crates/rdl-sql/`（扫描算子统计信息、会话配置）；
  - `crates/rdl-bench/`（新配置组、作业统计修复）；
  - `bench/profiles/local.toml`、`bench/profiles/cloud.toml` 的 `[bank]` 一节；
  - `docs/reports/T38.md`（新增）、`docs/reports/T29.md`（只在末尾加一行指向 T38）、`docs/upstream/datafusion-hash-join-spill-bank-sf10.md`（按本卡结果更新草稿）。
- **不能改：** `bench/queries/bank/*.sql`、数据生成器、正确性比对逻辑、J 栈的任何配置。

## 背景

T29 第 2 阶段（`docs/reports/T29.md` 的“本机 SF10”一节）的结果：

- 同样 8 GiB 预算下，Spark 两组 12 条查询全部跑完。
- DataFusion 跑不完：
  - R default 和 M 在 P2、P9 上被 cgroup OOM 杀掉；
  - `r/spill`（`FairSpillPool` 4.8 GB）在 P2、P9、P12 上报 `ResourcesExhausted`，21 次失败中有 3 次卡到 600 秒超时，没有报错。
- 所有失败都发生在 `HashJoinInput`。DataFusion 54 的 hash join 不能落盘，上游史诗是 apache/datafusion#24768。

这个结果决定“R 栈能不能替代 Hadoop 跑批”这个结论能否成立，所以不能只等上游。本卡在**不改查询、所有查询和规模共用同一套配置**的前提下，找出让 R 栈在 SF10 跑完 12 条查询的办法，并在 SF1 和 SF10 两个规模上与 J 栈对比。

协调者审查时发现一个可疑点：P2 是 `gl_entry`（5,843 万行）关联小表 `fx_rate`（加一个对 `gl_account` 的半关联）。另一侧很小，按理不该在构建侧用掉几 GB。而 `crates/rdl-sql/src/parallel_scan.rs` 中的 `ParallelIcebergScanExec` 没有实现统计信息（`partition_statistics` 返回未知）。DataFusion 的 `JoinSelection` 规则靠行数和字节数决定构建侧，以及是否用 `CollectLeft`。统计未知时，它可能按 SQL 的书写顺序把大表放在构建侧。这条需要先核实。

## 第 1 步：诊断（先做，结果决定第 2 步做多少）

在 SF10 数据上，对 P2、P9、P12 各跑一次 `EXPLAIN ANALYZE`：

- 用 `r/default` 的会话配置，在 worker 容器中执行，容器内存限制与 profile 相同。
- 跑不完时改用 `EXPLAIN`（不执行），并记录被杀前的进度。

在报告中写明以下内容：

1. 每个 `HashJoinExec` 的模式（`Partitioned` / `CollectLeft`）、构建侧（左侧）是哪张表、构建侧估计行数和实际行数。
2. 扫描算子报告的统计信息：调用 `partition_statistics(None)` 并打印，或从 `EXPLAIN VERBOSE` 中读取。
3. 结论：P2、P9、P12 的构建侧是否落在了大表一侧。

## 第 2 步：候选办法（按顺序评估，只改会话或扫描层，不改查询）

### A. 扫描算子报告统计信息（代码修复，属于本项目自身的缺陷）

在 `ParallelIcebergScanExec` 中实现统计信息：

- **行数：** 用本次扫描选中的数据文件的 `record_count` 之和。有删除文件时报告为不精确（`Inexact`）。
- **总字节数：** 用数据文件的 `file_size_in_bytes` 之和，标为 `Inexact`。
- **按分区报告：** `partition_statistics(Some(i))` 按该分区分到的 row group 汇总；拿不到时返回 `Inexact`，不要报错。
- **列级统计（min/max/null_count）：** 不要求。如果 Iceberg manifest 中有、且实现简单，可以加，并在报告中说明。
- **测试：** 用单元测试覆盖行数、有删除文件时的不精确标记、分区汇总。另外加一个测试：两表关联时，统计信息使 `JoinSelection` 把小表放到构建侧。

这一项是修 bug，**`rdl sql` 的默认行为也随之改变**，这是允许的。修完后重跑 TPC-H SF1 正确性测试（`it_tpch` 相关测试），确认 22/22 仍然 MATCH，并记录 TPC-H 耗时有无明显变化（只记录，不作为验收条件）。

### B. 计划和内存选项（会话配置，写进 profile）

以下选项只在基准 worker 的会话中设置，由 profile 的 `[bank]` 一节给出，所有查询、所有规模共用：

- `datafusion.optimizer.prefer_hash_join = false`：改用 sort-merge join。先在 DataFusion 54.2.0 源码中核实以下两点，并把核实结果和源码位置写进报告：
  - `SortMergeJoinExec` 在内存池不足时能否落盘；
  - FULL OUTER、LEFT SEMI、LEFT ANTI 是否都支持。
- `datafusion.execution.target_partitions`：当前等于容器 CPU 数（2）。提高分区数能让每个分区的构建侧变小，候选值 4、8。
- 内存池类型和占比：`FairSpillPool` 与 `GreedyMemoryPool`；占比 0.6 与 0.75。

### C. 预筛（只跑 P2、P9、P12，不计入正式结果）

在锁内用 SF10 数据对以下组合各跑 1 次冷、1 次热，记录状态、耗时、峰值内存、落盘字节数：

| 编号 | 统计信息（A） | 关联 | target_partitions | 内存池 |
| --- | --- | --- | ---: | --- |
| c1 | 有 | hash | 2 | 无 |
| c2 | 有 | hash | 2 | Fair 0.6 |
| c3 | 有 | sort-merge | 2 | Fair 0.6 |
| c4 | 有 | hash | 4 | Fair 0.6 |
| c5 | 有 | hash | 8 | Fair 0.6 |
| c6 | 有 | sort-merge | 4 | Fair 0.6 |

- 只有 A 完成后才跑 C。A 无法完成时停下汇报，不要跳过 A 直接调选项。
- 如果 c1 就能让三条查询全部 MATCH，说明根因是缺统计信息，B 的选项只作记录。
- 其他组合可以按诊断结果增加，最多 10 个，每个都写进报告。

**选定规则（预先约定，不能事后改）：** 在三条查询全部 MATCH 的组合中，选三条热轮耗时之和最小的一个，记为正式组 `r/joins`。如果没有任何组合能让三条全部 MATCH，停下汇报，不要继续第 3 步。

### D. `r/spill` 卡到超时

在预筛中观察 `r/spill`（即 c2 及以 Fair 内存池运行的组合）是否复现“卡到 600 秒、不报错”：

- 如果复现，在超时前对 worker 进程抓一次所有线程的调用栈（例如容器内 `gdb -p <pid> -batch -ex "thread apply all bt"`，或宿主机 `eu-stack`；工具不可用时说明原因），把栈摘要写进报告，判断是否为某个分区报错后其他分区仍在等待。
- 最多花 1 小时。复现不了就写“未复现”，不阻塞本卡。

## 第 3 步：作业统计修复（`bank_jobs.csv`）

T29 报告第 5 条：worker 被 OOM 杀掉并重启后，`bank_jobs.csv` 中该轮的作业行只覆盖重启后的那一段，自动报告中 R/M 的作业耗时因此偏小。

修改要求：

- 一轮作业的耗时等于该轮 12 条查询（含失败的）从第一条开始到最后一条结束的时间。
- 有任何查询失败时，该轮作业的状态为 `FAIL`，并列出失败的查询。
- 自动报告不再把不完整的作业当作作业耗时。
- 用单元测试覆盖“中途重启”和“部分失败”两种情况。

## 第 4 步：正式运行

在 `rdl-dev` 上，锁内运行。

| 规模 | 组 | 说明 |
| --- | --- | --- |
| SF1 | `r/default`、`r/joins`、`m/default` | 确认没有退化。A 改变了默认行为，所以 R default 和 M 也要重跑 |
| SF10 | `r/default`、`r/joins`、`m/default` | 主要结果 |

- J 栈不重跑，直接引用 T29 的 SF1 结果（`results/local/t29-full`）和 SF10 结果（`results/local/t29-sf10`），在报告中注明引用的目录。J 的配置和数据生成器都没变，所以可以直接比较。
- 本次灌数的行数和 Parquet 字节数必须与 T29 SF10 的数据规模表完全一致；对不上就说明数据和 J 栈不可比，停下汇报。
- 规则与 T29 相同：1 冷 5 热、静置 300 秒、`query_timeout_secs = 600`、容器限制不变。
- SF10 的结果目录为 `results/local/t38-sf10`，SF1 为 `results/local/t38-sf1`。
- 预计占锁 3–4 小时。开跑前看 `df -h ~`，剩余空间不足 25 GB 时停下汇报。
- 运行期间照 T29 的做法记录 `docker events` 中的 `oom` 和 `die` 事件，并设磁盘看门狗。

## 验收

| 项 | 方法 | 标准 |
| --- | --- | --- |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 统计信息 | 单元测试 + 第 1 步前后的 `EXPLAIN` 对比 | 扫描报告行数；关联选择的变化写进报告 |
| TPC-H 不退化 | TPC-H SF1 正确性测试 | 22/22 MATCH |
| SF10 跑完 | 正式运行 | `r/joins` 12/12 MATCH、84/84，无 OOM、无超时；`r/default` 和 `m/default` 的结果如实记录（A 修复后可能也能跑完） |
| 与 J 对比 | 报告 | SF1、SF10 两个规模下的作业耗时、CPU 秒、峰值内存、落盘字节数，口径与 T29 相同 |
| 作业统计 | 单元测试 + `bank_jobs.csv` | 失败作业标为 FAIL，耗时覆盖整轮 |

## 停止规则

- 第 2 步 A 无法实现，或实现后 TPC-H 正确性出错且 1 小时内修不好：停下汇报。
- 预筛中没有任何组合能让 P2、P9、P12 全部 MATCH：停下汇报，附诊断和预筛结果。
- 正式运行中 `r/joins` 出现 OOM 或超时：如实记为 FAIL，不得换组合重跑。在报告中说明，由开发者决定下一步。

## 报告（`docs/reports/T38.md`）

按 `docs/tasks/_REPORT_TEMPLATE.md` 写，必须包括：

1. 第 1 步的诊断：每条失败查询的构建侧、统计信息有无、根因结论。
2. A 的实现说明和 `EXPLAIN` 前后对比。
3. B 中 sort-merge join 落盘能力的源码核实结果。
4. 预筛表、选定的 `r/joins` 配置及选定理由。
5. D 的结论（复现 / 未复现 / 栈摘要）。
6. SF1 和 SF10 的正式结果表，并与 J 对比。
7. 建议：是否把 `r/joins` 的会话配置设为 `rdl sql` 的默认值，并给出理由。只写建议，不在本卡改默认值；A 的修复除外。
8. 上游：
   - 按结果更新 `docs/upstream/datafusion-hash-join-spill-bank-sf10.md`。如果根因主要是本项目缺统计信息，要相应改写或撤下评论草稿，不能把我们自己的问题当作上游数据点。
   - 如果 sort-merge join 也有问题，查重后再起草。
   - 只起草，不发布。

## 交付

- 一个 PR，分支 `task/T38-bank-sf10-joins`。
- 原始结果留在 `rdl-dev`，不提交。PR 合并后归档到 `/mnt/nas/rustdatalake/T38/`（只放结果，不放 `target`），然后删除任务目录的 `target`。
- 新增依赖（如有）在报告中写明理由。
