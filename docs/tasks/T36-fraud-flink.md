# T36 实时反欺诈基准：Flink 基线（F 栈）

- **里程碑：** M9（行业场景基准）
- **前置任务：** T33（`bench/fraud/CONTRACT.md`、`rdl bench fraud`、`ref` 组已合并）。可与 T34、T35 并行。
- **范围：**
  - `bench/fraud/groups/f-default/`、`f-tuned/`、`f-tuned-kafka/`（新增）：各组的 `compose.yaml`、`group.toml`；
  - `bench/fraud/flink/`（新增）：Flink 作业源码和构建文件，在 Dockerfile 的多阶段构建中编译；
  - `bench/fraud/profiles/rdl-dev2.toml` 中 F 组的资源与调优段；
  - `versions.lock`（Flink 镜像、Kafka 连接器、Iceberg Flink 运行时、Redis 客户端等版本）；`docs/reports/T36.md`。
- **性质：** 只新增基准组，不改 `rdl-fraud` 的公共代码，不改其他栈。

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


开发者 2026-12-09 确定加入 Flink 基线。Flink 是逐条处理的流式引擎，新鲜度预计远好于 Spark 微批，可能接近 RisingWave。这是要测的结论之一，照实记录。

## 第 1 步：选定版本

- 截至 2026-12-09，最新稳定版为 Flink 2.3.0，但官方下载页列出的 Kafka 连接器 5.0.0 只标明兼容 Flink 2.1.x、2.2.x。
- 选**最新稳定版中有官方 Kafka 连接器支持的版本**，同时确认有对应的 Iceberg Flink 运行时。在报告中附官方下载页与兼容表的链接。
- 镜像 digest、连接器和运行时 jar 的版本与校验和写进 `versions.lock`。

## 第 2 步：作业实现

- **特征计算优先用 Flink SQL**，与 RisingWave 的 SQL 对齐；SQL 表达不了契约语义的地方用 DataStream API（Java）。
- 用 Kafka 连接器读 `txn`、`transfer` 主题，JSON 格式，事件时间加 2 秒水位线。
- **W1：**
  - 按 `(account_id, bucket_start)` 做有状态聚合，以更新流形式输出；
  - `w1_day_merchants` 精确去重（`COUNT(DISTINCT ...)` 或 DataStream 状态中的集合），不能用近似算法。
- **W2：**
  - 分桶与去重同上；
  - 告警按契约“首次成立时产出、每键只产出一次”，用键控状态记录是否已产出，写入 `alerts` 主题。撤回流不能直接写出。
- **Redis sink：** Flink 2.x 没有官方 Redis 连接器，用 DataStream 自定义 sink（Lettuce 或 Jedis），按契约的键格式和 TTL 写入，批量写入并在 checkpoint 时刷新。sink 的批量大小和刷新间隔写进 profile，它们直接影响新鲜度，要在报告中说明。
- Flink 2.0 已移除 queryable state，所以 Flink 只能经 Redis 提供在线查询。
- **落湖：** 用 Iceberg Flink sink 把 `txn` 和 `decisions` 写进 HMS 管理的 Iceberg 表（存储在 MinIO）。HMS、Postgres、MinIO 的镜像和版本与 J 栈相同；compose 放在本卡的组目录下，不改 `bench/stacks/j/`。它的资源计入 F 栈。

## 第 3 步：三个组

| 组 | 配置 |
| --- | --- |
| `f/default` | 默认状态后端（HashMap）、默认 checkpoint 设置、默认 `execution.buffer-timeout`、默认并行度 |
| `f/tuned` | RocksDB 状态后端（启用增量 checkpoint）、较小的 `execution.buffer-timeout`、按核数设并行度、调整 checkpoint 间隔和 Redis sink 刷新间隔等，写进 profile 并逐项说明理由 |
| `f/tuned-kafka` | 与 `f/tuned` 相同，消息队列换成 T33 提供的 Apache Kafka（KRaft） |

- 部署为一个 JobManager 加一个 TaskManager（会话模式或应用模式，选资源开销小的，理由写进报告）。JobManager 和 TaskManager 的内存上限写进 profile，合计与 R 栈的引擎预算相同。
- 所有容器按 `rdl-dev2.toml` 的 cpuset 和内存上限运行。
- checkpoint 存储放在本组的 MinIO 上。

## 第 4 步：测量需要的额外数据

- 通过 Flink REST API 记录 checkpoint 耗时、反压情况、各算子的处理速率和水位线延迟，写进结果目录，用来解释新鲜度。

## 验收

| 项 | 方式 | 通过条件 |
| --- | --- | --- |
| 版本 | 报告 | 写明所选版本和兼容依据 |
| 一致性 | `rdl-dev2` 锁内运行 `rdl bench fraud run --group <组> --workload w1/w2 --source synthetic --rates 500` 后跑 `rdl bench fraud check` | 三个组的 W1 分桶、去重表，以及 W2 告警，全部 MATCH |
| 离线判定 | T33 的离线判定一致性检查 | 与参考实现完全一致 |
| 冒烟档位 | `--rates 500,1000,2000` 各 2 分钟 | 输出时延、新鲜度、告警时延、checkpoint 与反压统计和资源；报告列表，并注明只是冒烟 |
| 数据集 | 用 Sparkov 回放 W1、IBM AML HI-Small 回放 W2，各 2 分钟 | 一致性 MATCH；开发者尚未下载数据集时写“未验证” |
| 清理 | 锁内最后一步 | 没有残留的容器和数据卷 |

## 停止规则

- 找不到同时有官方 Kafka 连接器和 Iceberg Flink 运行时的稳定版本：停下汇报，列出候选版本和缺什么。
- Flink 无法精确实现契约中的某项语义：停下汇报，附最小复现；不要改契约，也不要改成近似实现。
- `f/default` 在低档位就跟不上：照实记录，不要调参把它“修好”。

## 交付

一个 PR，分支 `task/T36-fraud-flink`，报告 `docs/reports/T36.md`，包括：版本选择依据、作业结构（SQL 和 DataStream 各用在哪里）、精确去重和告警的实现方式、Redis sink 的批量与刷新设置、各组配置与调优理由、冒烟结果表、checkpoint 与反压统计、占锁时长。
