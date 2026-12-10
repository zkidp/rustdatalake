# T35 实时反欺诈基准：Spark Structured Streaming 基线（J 栈）

- **里程碑：** M9（行业场景基准）
- **前置任务：** T33（`bench/fraud/CONTRACT.md`、`rdl bench fraud`、`ref` 组已合并）。可与 T34、T36 并行。
- **范围：**
  - `bench/fraud/groups/j-default/`、`j-tuned/`、`j-tuned-kafka/`（新增）：各组的 `compose.yaml`、`group.toml`；
  - `bench/fraud/spark/`（新增）：Spark 流作业源码和构建文件，在 Dockerfile 的多阶段构建中编译；
  - `bench/fraud/profiles/rdl-dev2.toml` 中 J 组的资源与调优段；
  - `versions.lock`（构建镜像、Redis 客户端等版本）；`docs/reports/T35.md`。
- **性质：** 只新增基准组，不改 `bench/stacks/j/`（TPC-H 与 bank 用的 J 栈），不改 `rdl-fraud` 的公共代码。

## 背景

开工前先读 `docs/FRAUD.md` 和 `bench/fraud/CONTRACT.md`。**契约是唯一依据**：分桶、去重和告警的结果必须与契约中的参考实现逐行一致。

> **T33 合并后的契约要点（2026-12-10，协调者补充；与本卡其他文字冲突时以 `bench/fraud/CONTRACT.md` 为准）：**
> - **Redis 格式已改：** 不是哈希 + TTL，而是每行一个**字符串键**、值为整行 JSON（`w1:{a}:{b}`、`w1d:{a}:{day}`、`w2:{a}:{h}`、`w2d:{a}:{day}`），整行 upsert。能设 TTL 的引擎用 `SET … EX`（4200 / 172800 / 90000 / 172800 秒）；RisingWave 用时间过滤产生撤回，由 sink 发 `DEL`。W2 也要写 Redis（`w2:`、`w2d:`），一致性检查会比较。
> - **保留期：** 真正的要求是“至少保留最近 1 小时的桶”，检查器只比较这个范围。
> - **主题都是 1 个分区**，offset 顺序就是全序；告警“首次成立”按 `transfer` 主题的 offset 顺序判定，不按事件时间。引擎不得自行创建主题或改分区数。契约 §6 给了 RisingWave / Spark / Flink 各自的可行实现。
> - **告警消息**除 `trigger_event_time` 外还要带 `trigger_transfer_id`。
> - **迟到：** 参考实现迟到数大于 0 时该档记为 `LATE`，不算通过；正常运行时为 0。
> - **组挂接：** 新组按 `bench/fraud/groups/<组>/group.toml` 的约定接入（broker、特征存储、compose、服务、就绪检查、setup），参考 `ref` 和 `ref-kafka`；方案 B 直接复用公共 compose 里的 `kafka` 服务。
> - **机器：** 开发在 `rdl-dev2`（开发机，4 vCPU：被测栈 `0,2`、压测 `1,3`）；需要 8 vCPU 的集成测试可在测试机 `rdl-dev3` 上做（被测栈 `0,1,4,5`、压测 `2,3,6,7`，到 2026-12-20 为止）。正式结果在 T37 统一在 `rdl-dev3` 上跑，本卡产出的时延数字只作冒烟，不作结论。
> - **为 T37 做准备：** 新增 `bench/fraud/profiles/rdl-dev3.toml`（以 `rdl-dev2.toml` 预留的 8 vCPU 划分为准）由第一个用到它的引擎卡加上，其他卡复用。
> - **集成测试**加进 AGENTS.md 手动测试列表的同时，也要加进 `.github/workflows/ci.yml` 的 `--skip` 列表（两处保持一致）。


Spark 版本沿用 `versions.lock` 中的 Spark 4.1.4 与 Iceberg 1.12.0。

**Spark 实时模式（RTM）不纳入**：Spark 4.1 的 RTM 只支持无状态查询，本基准的特征是有状态聚合（见设计“对比组”）。开工时再核实一次 Spark 4.1.4 的文档；如果 RTM 已支持有状态聚合，停下汇报，由协调者决定是否加 `j/rtm` 组。

## 要做什么

### 1. 作业实现

- 用 **Scala**（Spark 的原生 API）编写，不用 PySpark，避免 Python 往返的额外开销影响对比。构建在 Dockerfile 的多阶段构建中完成，构建工具和依赖版本固定。
- 用 Kafka source 读 `txn`、`transfer` 主题，JSON 解析，事件时间加 2 秒水位线（`withWatermark`）。
- **W1：**
  - 按 `(account_id, bucket_start)` 做有状态聚合，输出模式为 `update`，在 `foreachBatch` 中按契约的键格式和 TTL 批量写 Redis（pipeline 写入）；
  - `w1_day_merchants` 精确去重：用 `flatMapGroupsWithState` / `transformWithState` 维护集合，或用其他能精确去重的方式。不能用 `approx_count_distinct`。
- **W2：**
  - 分桶与去重同上；
  - 告警按契约“首次成立时产出、每键只产出一次”：用有状态算子记录每个 `(account_id, day, rule)` 是否已产出，写入 `alerts` 主题。
- `last_city_id` 等字段的取法严格按契约实现。
- **落湖：** 另起一条查询，把 `txn` 和 `decisions` 写进 HMS 管理的 Iceberg 表（存储在 MinIO），沿用 J 栈的 HMS、Postgres、MinIO 组件和版本。它的资源计入 J 栈。

### 2. 三个组

| 组 | 配置 |
| --- | --- |
| `j/default` | 默认触发（尽快开始下一个微批）、默认状态存储（HDFSBackedStateStore）、默认 shuffle 分区数 |
| `j/tuned` | RocksDB 状态存储、`trigger(processingTime = "0 seconds")`、shuffle 分区数按核数设定、调整 Kafka 读取的 `maxOffsetsPerTrigger` 等，写进 profile 并逐项说明理由 |
| `j/tuned-kafka` | 与 `j/tuned` 相同，消息队列换成 T33 提供的 Apache Kafka（KRaft） |

- 部署为单机 `local[*]` 还是 standalone master + worker，选资源开销更小、同时又贴近生产的那种，理由写进报告。driver 和 executor 的内存上限写进 profile，与 R 栈的引擎预算相同。
- 所有容器按 `rdl-dev2.toml` 的 cpuset 和内存上限运行。

### 3. 测量需要的额外数据

- 从 `StreamingQueryProgress` 记录每个微批的耗时、输入行数、处理速率和状态行数，写进结果目录。这些数据用来解释新鲜度：Spark 的新鲜度大致等于“等待下一个微批开始”加“微批处理时间”。

## 验收

| 项 | 方式 | 通过条件 |
| --- | --- | --- |
| 一致性 | `rdl-dev2` 锁内运行 `rdl bench fraud run --group <组> --workload w1/w2 --source synthetic --rates 500` 后跑 `rdl bench fraud check` | 三个组的 W1 分桶、去重表，以及 W2 告警，全部 MATCH |
| 离线判定 | T33 的离线判定一致性检查 | 与参考实现完全一致 |
| 冒烟档位 | `--rates 500,1000,2000` 各 2 分钟 | 输出时延、新鲜度、告警时延、微批统计和资源；报告列表，并注明只是冒烟 |
| 数据集 | 用 Sparkov 回放 W1、IBM AML HI-Small 回放 W2，各 2 分钟 | 一致性 MATCH；开发者尚未下载数据集时写“未验证” |
| 清理 | 锁内最后一步 | 没有残留的容器和数据卷 |

## 停止规则

- Spark 4.1.4 无法精确实现契约中的某项语义：停下汇报，附最小复现；不要改契约，也不要改成近似实现。
- `j/default` 在 500 TPS 下就跟不上（消费滞后持续增长）：照实记录，这是 default 配置的结论，不要调参把它“修好”。
- 需要升级 Spark 或 Iceberg 版本：停下询问。

## 交付

一个 PR，分支 `task/T35-fraud-spark`，报告 `docs/reports/T35.md`，包括：作业结构、精确去重和告警的实现方式、各组配置与调优理由、部署形态的选择、冒烟结果表、微批统计、RTM 核实结果、占锁时长。
