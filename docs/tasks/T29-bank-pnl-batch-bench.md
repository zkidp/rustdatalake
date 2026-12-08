# T29 行业场景基准：分行每日损益批量作业

- **里程碑：** M9（行业场景基准）
- **前置任务：** 无。复用 T14 的基准框架（`rdl-bench`、`rdl bench`）和 T13 的对照栈（`bench/stacks/m`、`bench/stacks/j`）。可与 T27/T28 并行，但都会改 `crates/rdl-cli/src/main.rs` 和 `docs/PLAN.md`，合并时注意冲突。
- **范围：** `crates/rdl-loader`（新数据生成器）、`crates/rdl-bench`（工作负载可选）、`bench/queries/bank/`、`crates/rdl-cli` 中 `rdl seed` 与 `rdl bench` 的参数、`docs/reports/T29.md`。

## 背景与目标

TPC-H 的结论已经有了：调优后的 Spark 在 SF1 慢 4.78 倍、SF10 慢 2.77 倍，Spark 默认配置在 SF10 内存溢出。银行用户更关心的是自己的典型批量作业：**每天收盘后，把全部分行的损益汇总一遍**。原来跑在 Hadoop + Spark 上。

本卡要回答的问题：用一套贴近银行总账的模拟数据和一个"每日损益作业"，三套栈（R、M、J default/tuned）各需要多少时间、内存和 CPU。

结论只陈述测得的数字。这仍然是批量 SQL 路径，结果和 TPC-H 相近是可以接受的结论，不要为了"有差异"去调整负载。

## 数据模型（全部模拟生成，不使用任何真实银行数据）

由新的生成器 `rdl_loader::write_bank` 生成，CLI 为 `rdl seed bank-sf1` / `rdl seed bank-sf10`，固定随机种子，同一种子两次生成的数据逐字节相同。三套栈读同一份 Parquet 文件，J 栈沿用 `bench/stacks/README.md` 中"临时 Lakekeeper 写入 + `register_table` 注册到 HMS"的做法。

| 表 | 内容 | 规模（SF1，SF10 只放大事实表和账户数） |
| --- | --- | --- |
| `bank.region` | 区域（总行下的大区） | 约 10 行 |
| `bank.branch` | 分行，含所属区域、开业日期 | 约 500 行 |
| `bank.gl_account` | 会计科目：利息收入、利息支出、手续费及佣金收入、营业费用、资产减值损失、其他收入等，含损益方向与层级 | 约 200 行 |
| `bank.product` | 产品线：对公贷款、个人贷款、存款、理财、银行卡等 | 约 50 行 |
| `bank.fx_rate` | 每日汇率（USD、EUR、HKD、JPY 对 CNY） | 天数 × 币种 |
| `bank.budget` | 分行 × 科目 × 月的预算 | 约 10 万行 |
| `bank.gl_entry` | 总账分录（事实表）：`entry_id`、`batch_id`、`posting_date`、`branch_id`、`gl_account_id`、`product_id`、`account_id`（可空，费用类分录没有客户账户）、`cost_center_id`、`currency`、`debit_credit`、`amount` | SF1 约 600 万行，SF10 约 6000 万行，覆盖 90 天 |
| `bank.account` | 客户账户：开户分行、产品、客户分层、开户日期、状态（含休眠、销户） | SF1 约 100 万行 |
| `bank.account_balance` | 账户日终余额快照：`account_id`、`balance_date`、`currency`、`balance`。只保留最近 30 天 | SF1 约 3000 万行（量级大于分录表，用于大表对大表关联） |
| `bank.ftp_rate` | 内部资金转移定价（FTP）利率：按产品 × 期限档 × 日期 | 约 50 × 10 × 天数 |
| `bank.cost_center` / `bank.allocation_rule` | 总行成本中心，以及把成本按权重分摊到各分行的规则（一个成本中心对应多个分行） | 约 100 个成本中心，约 5 万条规则 |

要求：

- 金额一律用 `DECIMAL(18,2)`，不用浮点，避免两个引擎因浮点误差对不上。
- 每个 `batch_id` 内借贷平衡。另外按固定比例（例如万分之一）注入不平衡的批次，供 P7 检出，比例写进报告。
- 分录按 `posting_date` 排序写入，表不分区（rdl-loader 目前只写无分区表，本卡不扩展分区写入）。报告中说明这一点，以及排序让文件级 min/max 统计可以按日期剪枝。
- 数据分布贴近真实：分行规模按长尾分布，交易量有工作日/周末差异，少数分行少数日期有大额异常。具体参数写进报告。
- 生成的 Parquet 总字节数与 TPC-H 同规模在一个数量级。实际行数和字节数写进报告。

## 每日损益作业（工作负载）

查询放在 `bench/queries/bank/pNN.sql`，同一份 SQL 文本供 DataFusion 和 Spark SQL 共用。确实需要方言差异时，另放 `pNN.spark.sql`，并在报告中列出差异。"当日"取数据中的最后一天，用固定日期常量写在 SQL 里，不要用 `CURRENT_DATE`。

| 编号 | 内容 |
| --- | --- |
| P1 | 当日各分行损益：按分行 × 损益科目大类汇总，外币按当日汇率折算为人民币 |
| P2 | 各分行月累计（MTD）和年累计（YTD）净利润 |
| P3 | 分行 × 产品线的净利息收入（利息收入减利息支出） |
| P4 | 实际对比预算：月累计按分行 × 科目算差异和差异率，取偏差最大的前 50 |
| P5 | 环比和同比：每个分行近 30 天每日净利润，用窗口函数 `LAG` 算日环比 |
| P6 | 区域内分行排名：按当月净利润 `RANK() OVER (PARTITION BY region ...)` |
| P7 | 数据质量：找出借贷不平衡的 `batch_id` 及差额 |
| P8 | 写回：把 P1 的结果写成 Iceberg 表 `bank.pnl_daily`（每天追加一个日期的数据） |
| P9 | FTP 资金成本：`account_balance` ⨝ `account` ⨝ `ftp_rate`，按账户日终余额 × 当日对应产品和期限的 FTP 利率算资金成本，再汇总到分行 × 产品线，得到扣除 FTP 后的净利息收入。这是大表对大表关联 |
| P10 | 费用分摊：总行成本中心的费用分录 ⨝ `allocation_rule`（一对多展开）分摊到各分行，再与分行自身损益合并 |
| P11 | 账户维度对账：`account` LEFT JOIN 当日分录（找出有余额但当日没有计息分录的账户，即漏计息检查），以及 `NOT EXISTS` 反关联（找出有分录但账户已销户的异常） |
| P12 | 预算全量对比：实际与预算按分行 × 科目 × 月做 FULL OUTER JOIN，有实际无预算、有预算无实际的行都要保留并标注 |

P1–P12 合起来要覆盖这些关联类型：内连接、LEFT、RIGHT（至少一处用 RIGHT JOIN 写法）、FULL OUTER、反关联（`NOT EXISTS` 或 `LEFT ... IS NULL`）、半关联（`EXISTS` 或 `IN`）、一对多展开、大表对大表。报告中列一张表，写明每条查询用到的关联类型，以及两个引擎各自选择的关联算法（DataFusion 的 `EXPLAIN` 与 Spark 的物理计划，例如 hash join、sort-merge join 还是 broadcast join）。

P8 的写法：
- Spark 用 `INSERT INTO`。
- R/M 栈先确认 `iceberg-datafusion 0.11` 是否支持 `INSERT INTO` 写 Iceberg 表，在报告中附源码或文档链接。
  - 支持：直接用它。
  - 不支持：用 `rdl-loader` 现有的 Iceberg 写入路径，把 DataFusion 的查询结果写进去。
- 两种写法都要计入作业耗时。报告写明用了哪一种。

**一次"每日作业"** = 按顺序执行 P1–P12。

## 测量

沿用 T14 的指标和采样方式（cgroup 内存、CPU 秒、每秒采样），新增：

1. **整轮作业耗时：** P1–P12 总时间，冷轮 1 次、热轮按 profile 的 `warm_rounds`，取中位数。逐条查询的耗时也要记录。
2. **增量日：** 追加第 91 天的分录（约 1/90 的数据量），然后再跑一次每日作业。分别记录追加耗时和作业耗时，用来模拟"每天跑一次"的真实节奏。R/M 栈用 `rdl-loader` 追加；J 栈用同一份数据文件，按 T13 的做法注册或追加（具体方式写进报告，保证三栈读到的仍是同一份文件）。
3. **峰值内存与失败：** 记录每套栈、每种配置的峰值内存。出现 OOM 或超时就记为 FAIL，保留原始输出，不要通过加内存把它"修好"（J tuned 本来就是调优配置）。
4. **逐条查询的资源：** 关联多的查询是这次的重点，不能只看整轮。每条查询单独记录耗时、峰值内存（查询期间采样的最大值减去查询开始前的值）和 CPU 秒。表格按"关联最重的几条"排在前面。
5. **落盘（spill）：** Spark 在内存不够时会把 shuffle 和排序数据写到磁盘，DataFusion 目前在 `rdl-sql` 和基准 worker 中**没有配置内存池和落盘目录**，内存不够时会被 cgroup 直接杀掉。因此：
   - R/M 栈先按现状跑（记为 `r/default`、`m/default`），如实记录。
   - 再加一组 `r/spill`：给 DataFusion 会话配置有上限的内存池（例如 `FairSpillPool`，上限按 profile 中 DataFusion 容器内存的固定比例）和落盘目录，让 hash join、排序、聚合可以落盘。配置写进 profile，不同规模用同一套配置，不允许按查询单独调。M 栈不需要这一组。
   - 记录落盘字节数：Spark 取 event log 或 REST API 中的 `diskBytesSpilled`，DataFusion 取执行计划指标中的 `spill_count` 和 `spilled_bytes`。
   - `r/spill` 的实现只改基准 worker 的会话配置，`rdl sql` 的默认行为不在本卡改动；是否把它变成 `rdl sql` 的默认值，看本卡结果再由开发者决定。

## 正确性

银行负载没有官方参考答案，改用"两个引擎互相印证"：

- P1–P7、P9–P12 的结果要在 R（DataFusion）和 J（Spark）之间逐行一致（排序后比较，`DECIMAL` 精确相等）。不一致记为 MISMATCH，原样写进报告，不得改写查询来凑一致。
- 生成器有单元测试：用一个很小的固定种子样例（例如 3 个分行、2 天），手算出 P1、P4、P7 的期望值，写成测试断言。
- `bank.pnl_daily` 写回后行数和 P1 结果一致。

## 运行

- **工作负载选择：** `rdl bench run` 增加 `--workload tpch|bank`，默认 `tpch`。TPC-H 路径的行为、输出格式和现有测试全部不变。
- **本机（本卡必做）：** 在 rdl-dev 上用 `local` profile 跑 `bank-sf1`，覆盖 R default、R spill、M default、J default、J tuned 五组。所有 Docker 操作在 `flock /tmp/rdl-docker.lock` 内进行，最后一步清理。结果目录只保留在 rdl-dev，不提交。
- **本机 SF10（尽量做）：** `local` profile 为 12 GiB 预算，跑 `bank-sf10`。J default 预期可能 OOM，如实记录。
- **云上（不在本卡）：** 是否在云上复跑由开发者决定，另行派发。本卡只需保证 `cloud` profile 能选 `--workload bank`。

## 验收

- `rdl seed bank-sf1` 在 R 栈上能生成全部表。同一种子两次生成的数据校验和一致，有测试。
- `rdl bench run --workload bank` 能跑完五组，输出格式与 TPC-H 相同，`rdl bench report` 能直接生成图表（图上的查询标签为 P1–P12）。
- 本机 SF1：各组 P1–P7、P9–P12 全部 MATCH（或如实列出 MISMATCH 并分析原因）。
- `docs/reports/T29.md` 按 `docs/tasks/_REPORT_TEMPLATE.md` 填写，包括：
  - 数据规模（行数、字节数）
  - 生成参数
  - 五组的整轮作业耗时、逐条耗时、增量日耗时、峰值内存、CPU 秒（表格）
  - 逐条查询的峰值内存、CPU 秒、落盘字节数，以及关联类型和关联算法对照表
  - P8 用的是哪种写法
  - 方言差异
  - 已知局限：单机、模拟数据、表不分区、只有本机结果
- 遵守 `AGENTS.md`：fmt、clippy、`cargo test --workspace` 全部通过；新增依赖写进报告并说明理由。

## 约束

- 只用模拟数据。不要出现真实银行、真实分行或真实客户的名称，也不要使用任何真实数据集。
- 不要把 rdl-dev 的 IP、主机名、用户名或密钥写进仓库或报告，只称 `rdl-dev`。
- 不要删除 rdl-dev 上别人的镜像，`rdl-compactor:local` 必须保留。
- 不改 TPC-H 查询、答案和现有基准结果。
- 不对外发布任何结果。结论是否进 README，由开发者审阅报告后决定。

## 第 2 阶段：本机 SF10（2026-12-09 补充）

SF1 结果已合并（#32）。SF1 下 DataFusion 在 P9 内存上涨约 3 GiB，没有触及 `r/spill` 的内存池上限；DataFusion 54 的 hash join 又不能落盘（apache/datafusion#24768）。所以关联多的负载能否扛住，要看 SF10。本阶段只跑数、写报告，不改代码。

### 准备情况（协调者已完成）

- `rdl-dev` 已删除 T23、T24、T27 的 `target`，剩余约 31 GB。
- `~/work/rustdatalake-T29` 的 release 构建（提交 `6f26068`）与合并后的 main 代码相同，只差报告，直接使用，不重新编译。报告中写明所用提交。

### 运行

1. 开工前 `df -h ~`，剩余不足 25 GB 就停下汇报。运行中如果剩余低于 10 GB，中止并汇报。
2. 全部在 `flock /tmp/rdl-docker.lock` 内执行：`rdl bench all --workload bank --profile local --scale 10`，结果目录放在 `results/local/t29-sf10`。预计占锁 5 小时以上，报告中写明占锁时长。
3. 不改 profile：`query_timeout_secs = 600`、DataFusion 8 GiB、`r/spill` 内存池占比 0.6，全部保持不变。超时或 OOM 一律如实记为 FAIL，不加内存，不改查询，也不改 `prefer_hash_join` 一类计划选项。
4. 出现 FAIL 时，分清并记录失败方式：
   - DataFusion 内存池报错（`ResourcesExhausted`）：附完整错误文本；
   - 容器被 cgroup 杀掉：附 `docker inspect` 的 `OOMKilled` 和退出码；
   - 查询超时；
   - Spark 的 `OutOfMemoryError`。
   `r/spill` 和 `r/default` 的失败方式不同，本身就是结论，要分别写清。
5. 跑完后照常清理：各栈 `down -v`，确认没有残留的容器和数据卷。

### 报告

- 新开分支 `task/T29-sf10`，开一个 PR，只改 `docs/reports/T29.md`：新增“本机 SF10”一节，格式与 SF1 相同，包括数据规模、作业表、逐条资源表、关联算法和落盘字节。另加一张 SF1 对比 SF10 的放大倍数表（耗时、峰值内存、CPU）。
- 如果 R 在 P9 因 hash join 不能落盘而失败，按 AGENTS.md 的规则，在 `docs/upstream/` 起草一条给 apache/datafusion#24768 的评论，附复现数据（行数、内存预算、错误文本）。只起草，不发布。
- PR 合并后删除 `~/work/rustdatalake-T29/target`。原始结果留在 `rdl-dev`，不提交。
