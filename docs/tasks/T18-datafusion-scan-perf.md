# T18 DataFusion 读 Iceberg 偏慢的调查

- **里程碑：** M5
- **前置任务：** T08
- **范围：** `crates/rdl-cli/tests/it_scan_perf.rs`（新建，调查用的测量程序）、`docs/reports/T18.md`。修复阶段另见“修复”一节。
- **性质：** 先调查、后修复。调查阶段只新增测量代码，不改动 `rdl-sql`、`rdl-loader` 的行为。

## 背景

T08 在 `rdl-dev`（4 核）上用 release 构建跑 SF1，22 条查询全部 MATCH，但单条执行时间是 0.8–12 秒，Q1 为 5.7 秒，Q6 为 4.8 秒。DataFusion 在同等机器上直接读本地 Parquet，SF1 的 Q1、Q6 通常在 1 秒左右或更低。这个差距会直接决定 T14/T15 的基准结论，所以要先弄清楚时间花在了哪一层。

已排除：debug 构建（T08 用的是 `cargo test --release`）；规划耗时（各查询 plan_ms 都在 60 ms 以内）。

## 待验证的假设

逐条用数据证实或排除，不要只凭阅读代码下结论。

- **H1 扫描没有并行。** `iceberg-datafusion` 0.11 的扫描算子可能只输出 1 个分区，Parquet 解码在单线程里完成，DataFusion 只能在扫描之后再重分区。查 `EXPLAIN ANALYZE` 里扫描算子的分区数，以及扫描期间的 CPU 利用率（4 核满载约 400%）。
- **H2 行组过小。** T07 的加载器把每个行组限制为 8,192 行（`writer_properties` 中的 `set_max_row_group_row_count(Some(BATCH_ROWS))`），lineitem 因此约有 730 个行组。Parquet 的常规值是 10 万到 100 万行。行组太小意味着元数据多、读请求多、压缩和向量化效率低。用 `parquet` crate 读出 lineitem 数据文件的行组数和平均大小。
- **H3 对象存储访问开销。** 经 OpenDAL 读 RustFS 时，每个列块一次范围请求，没有合并或预取。统计一次 Q6 发给 RustFS 的 GET 次数和总字节数（可从 RustFS 访问日志或 OpenDAL 的 tracing 日志取）。
- **H4 其他。** 测量中发现的其他原因，如实记录。

## 测量方法

在 `rdl-dev` 的 Docker 排他锁内执行，锁内最后一步清理。数据统一用 `rdl_loader::write_tpch` 写入的 SF1，各方式读的是**同一批数据文件**或其逐字节导出。每种方式、每条查询跑 1 轮冷、3 轮热，取热查询的中位数。测量程序写成 `#[ignore]` 的集成测试，用 `--release` 运行，结果输出成表格贴进报告。

| 方式 | 读取路径 | 用来隔离什么 |
| --- | --- | --- |
| A | DataFusion 直接读本地 Parquet（用 `rdl_loader::export_parquet` 导出，或把 Iceberg 数据文件下载到本地） | 理论上限，排除存储和 Iceberg |
| B | DataFusion `ListingTable` 经 S3 读 RustFS 上**同一批** Iceberg 数据文件（文件路径从表的当前快照取） | 只加上对象存储这一层 |
| C | 现在的 `rdl_sql::connect` + `run_query` 路径 | 加上 iceberg-datafusion |
| A′、B′ | 用默认行组大小（不设上限）重新导出或写入一份数据，再测 A 和 B | 单独看 H2 的影响 |

查询至少包括 Q1、Q3、Q6、Q9、Q18、Q21，文本直接用 `bench/queries/tpch/` 里的文件。

还要采集：
- 方式 C 下 Q1 和 Q6 的 `EXPLAIN ANALYZE` 全文；
- 每种方式跑 Q1 时的 CPU 利用率（读 cgroup 的 `cpu.stat`，或每秒采样 `top`）；
- lineitem 的数据文件数、每个文件的行组数、行组平均字节数；
- Q6 在方式 B 和 C 下对 RustFS 的请求次数与字节数。

方式 B 需要 DataFusion 的 S3 对象存储支持，可以作为 `rdl-cli` 的 dev-dependency 引入（例如 `object_store` 的 `aws` 特性，版本与 datafusion 54.2.0 所用的一致），在报告里说明理由。

## 交付

`docs/reports/T18.md` 包含：
1. 上面的测量表和采集数据；
2. 每个假设的结论：成立、不成立或部分成立，附证据；
3. 时间主要花在哪一层，比例大概多少；
4. 修复方案清单，每项写明：改哪里、预计收益、是否影响三套栈的公平性、属于本项目还是上游。

## 修复

调查完成后**先停下**，把报告交给开发者，由开发者决定做哪些修复。获准后按下面的边界实施，可以在同一个 PR 里，也可以拆成新的 PR：

- **允许：**
  - 调整 `rdl-sql` 的会话配置，例如 `target_partitions`、批大小、iceberg 扫描的并发参数；
  - 调整 `rdl-loader` 的写入参数，例如行组大小。这会改变三套栈共用的数据布局，属于公平的改动，但改完要重跑 T08 的 `it_tpch`，并在 `rdl.loader.*` 表属性里记录新参数；
  - 在 `rdl-sql` 里实现一个仍然基于 Iceberg 元数据规划文件的扫描，比如把 `plan_files` 得到的 FileScanTask 分到多个分区并行读。这种改动只有在开发者批准后才能做；
  - 为上游问题准备最小复现和 issue 草稿，由开发者本人提交。
- **修复的验收：**
  - `it_tpch` 仍然 22/22 MATCH；
  - 用同样的测量方法重测方式 C，在报告里给出修复前后的对比表。

## 停止规则

- 不许改写查询文本，不许为了提速放宽或跳过 T08 的结果比对。
- 不许绕过 Iceberg 元数据直接按目录读 Parquet，作为 R 栈的正式查询路径。方式 A 和 B 只用于对照测量。
- 不许缓存查询结果，或者做任何只对基准有效的特殊处理。
- 不许升级 `datafusion` 或 `iceberg-*` 的版本。如果确认只有升级才能解决，停下上报，由开发者决定是否改 `versions.lock`。
- 某项修复会让 R 栈比 J、M 栈多得到一项对方得不到的好处，例如只给 R 栈的数据改布局：停下上报。
