# T34 实时反欺诈基准：RisingWave 实现（R 栈）

- **里程碑：** M9（行业场景基准）
- **前置任务：** T33（`bench/fraud/CONTRACT.md`、`rdl bench fraud`、`ref` 组已合并）
- **范围：**
  - `bench/fraud/groups/r-direct-default/`、`r-direct-tuned/`、`r-redis/`（新增）：各组的 `compose.yaml`、`group.toml`、SQL；
  - `bench/fraud/r/`（新增）：RisingWave 的 source、物化视图、sink SQL，W1 和 W2 共用；
  - `bench/fraud/profiles/rdl-dev2.toml` 中 R 组的资源与调优段；
  - `versions.lock`（如需新增镜像）；`docs/reports/T34.md`。
- **性质：** 只新增基准组，不改 `deploy/` 下 `rdl up` 的 RisingWave profile，不改 `rdl-fraud` 的公共代码（发现契约或公共代码有问题时，停下汇报，由协调者决定是否回到 T33 修）。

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


RisingWave 版本沿用 `versions.lock` 中的 `risingwave` v3.1.2，不升级。

## 要做什么

### 1. 数据接入

- 用 RisingWave 的 Kafka source 读 Redpanda 的 `txn`、`transfer` 主题，JSON 格式，事件时间列加 2 秒水位线。
- 解析按契约中的字段和类型进行；`amount_cents` 用 `BIGINT`。

### 2. W1 特征

- 物化视图 `w1_bucket`：按 `(account_id, bucket_start)` 聚合 `cnt`、`sum_cents`、`max_cents`、`small_cnt`、`last_event_time`、`last_city_id`。`last_city_id` 的取法（同一毫秒多笔时取 `txn_id` 最大的那笔）要严格按契约实现。
- 物化视图 `w1_day_merchants`：按 `(account_id, day)` 精确去重计数。
- **只保留 1 小时 10 分钟内的桶**：用 RisingWave 的时间过滤或 TTL 机制清理旧状态，避免状态无限增长。写明用的是哪种机制，以及它对一致性检查的影响（检查只比较保留期内的桶）。

### 3. 三个组

| 组 | 判定服务查哪里 | 配置 |
| --- | --- | --- |
| `r/direct-default` | RisingWave，PG 协议点查 `w1_bucket`、`w1_day_merchants` | RisingWave 默认配置 |
| `r/direct-tuned` | 同上 | 调优：`barrier_interval_ms`、checkpoint 频率、并行度、compute 节点内存划分等，写进 profile 并逐项说明理由 |
| `r/redis` | Redis | 与 `r/direct-tuned` 相同的 RisingWave 配置，加 Redis sink，按契约的键格式和 TTL 写入 |

- 点查要走主键索引，用 `EXPLAIN` 确认不是全表扫描，结果写进报告。
- RisingWave 的部署形态与 `deploy/compose.risingwave.yaml` 相同（meta、compute、frontend、compactor），状态存储用 R 栈的 RustFS，不另起 MinIO。

### 4. W2 告警

- 物化视图算 `w2_bucket`、`w2_day_counterparties`。
- 告警按契约“首次成立时产出、每键只产出一次”：例如对 `(account_id, day, rule)` 取条件首次成立的那条记录，用 append-only 的 Kafka sink 写入 `alerts` 主题。**不能**把撤回或更新流直接写出去，造成同一个键产出多次。
- 告警中的 `trigger_event_time` 按契约给出。

### 5. 落湖

- 用 RisingWave 的 Iceberg sink，把 `txn` 和 `decisions` 写进 Lakekeeper 管理的 Iceberg 表（存储在 RustFS），并启用 rdl 的 compactor。
- 落湖不在请求路径上，但它的 CPU 和内存计入 R 栈资源。报告单独列出落湖的提交间隔、文件数和资源占用。

### 6. 资源与 CPU 划分

- 所有容器按 `rdl-dev2.toml` 的 cpuset 和内存上限运行，各组件的划分写进 profile，三个组相同。
- 判定服务、发生器、Redpanda、Redis 的资源由 T33 的公共部分负责，单独统计。

## 验收

| 项 | 方式 | 通过条件 |
| --- | --- | --- |
| 一致性 | `rdl-dev2` 锁内运行 `rdl bench fraud run --group <组> --workload w1/w2 --source synthetic --rates 500` 后跑 `rdl bench fraud check` | 三个组的 W1 分桶、去重表，以及 W2 告警，全部 MATCH |
| 离线判定 | T33 的离线判定一致性检查 | 与参考实现完全一致 |
| 冒烟档位 | 同上，`--rates 500,1000,2000` 各 2 分钟 | 输出时延、新鲜度、告警时延和资源；报告列表，并注明只是冒烟，正式结果由 T37 跑 |
| 数据集 | 用 Sparkov 回放 W1、IBM AML HI-Small 回放 W2，各 2 分钟 | 一致性 MATCH；开发者尚未下载数据集时写“未验证” |
| 点查计划 | `EXPLAIN` | 走主键，不全表扫描 |
| 清理 | 锁内最后一步 | 没有残留的容器和数据卷 |

## 停止规则

- RisingWave v3.1.2 无法精确实现契约中的某项语义（例如“只产出一次”的告警、精确去重）：停下汇报，附最小复现，按 AGENTS.md 起草上游 issue；不要改契约，也不要改成近似实现。
- RisingWave 的点查在 500 TPS 下判定时延 p99 就超过 100 毫秒：照实记录，不要为了达标而改架构，报告中分析原因。
- 需要升级 RisingWave 版本：停下询问。

## 交付

一个 PR，分支 `task/T34-fraud-risingwave`，报告 `docs/reports/T34.md`，包括：各组配置与调优理由、状态清理机制、点查计划、冒烟结果表、落湖统计、占锁时长。
