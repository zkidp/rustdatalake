# 实时入湖基准设计（M12）

- **状态：** 设计稿 v1（2026-12-13），待开发者评审。第 8 节的问题确定之前，不写任务卡。
- **作者：** 协调者。
- **相关文档：** [FRAUD.md](FRAUD.md)、[ERP.md](ERP.md)、[T29 报告](reports/T29.md)、[T37 报告](reports/T37.md)。

## 1. 摘要

T29、T38 和 T37 的结果说明，R 栈的强项是湖上的批量计算：SF10 下作业耗时是 Spark tuned 的 0.32 倍，CPU 0.23 倍，峰值内存 0.28 倍。在实时判定上，R 栈明显落后 Flink（T37：引擎 CPU 约 3 倍，新鲜度约差 60 倍）。

因此 R 栈的实时目标定为：**让批量要用的数据尽快进湖，而且进湖后马上能被高效地查到。** 本设计回答一个问题：

> 在相同的新鲜度目标下（1 秒、10 秒、60 秒可查），R 栈的实时入湖能否做到**资源最少**，并且**刚入湖的数据查询最快**？

我们不比谁写得最快。各方案都能做到几秒提交一次，提交越频繁，小文件和元数据就越多，要靠合并来还。比的是**写入、存储、目录、合并、查询这条链路的总成本**。

本期只做**只追加**的数据（交易流水、日志、事件）。带更新和删除的入湖（CDC、upsert）会遇到 T46/T47 的写入层问题，等那两张卡有结论后再做。

## 2. 场景

**数据：** 银行交易流水入湖。

- 复用 T37 的发生器和 W1 交易结构（`txn_id`、`event_time`、`account_id`、`merchant_id`、`amount_cents` 等 9 列），单行约 150–200 字节。
- 进湖后供每日批量使用：T29 那类分行损益作业，以及反洗钱的离线回溯。

**目标表：** `ingest.txn`。

- 按 `day(event_time)` 分区，Parquet + zstd，目标文件大小 128 MiB。
- 各组的建表参数完全一致，统一由 `rdl` 写好的 DDL 创建。

**速率档位：** 1,000 → 5,000 → 20,000 → 50,000 事件/秒，逐档推进，某档不达标就停。

参考量级：全澳 NPP 日均约 550 万笔（约 64 笔/秒），Woolworths 收银系统高峰超过 600 笔/秒（来源见 ERP.md 第 10 节）。1,000/秒已经覆盖单家大型零售或银行的交易流水，更高的档位用来找各方案的上限。

**新鲜度档位（提交间隔）：**

| 档位 | 各组的提交间隔 | 新鲜度 p99 达标线 | 对应的业务 |
|---|---|---|---|
| F1 | 1 秒 | ≤ 5 秒 | 准实时大屏、实时对账 |
| F10 | 10 秒 | ≤ 20 秒 | 盘中风控回溯、运营看板 |
| F60 | 60 秒 | ≤ 90 秒 | 小时级批量的增量输入 |

每个“速率 × 新鲜度”组合是一档，每档 300 秒预热、600 秒测量，然后停发并排空，规则与 T37 修订 1 相同。另有一项 **1 小时浸泡**：在 F10 下，取各组的最高可持续速率跑 1 小时，看小文件、快照和元数据的累积，以及合并能不能跟上。

## 3. 对比组

### 3.1 两阶段设计：先比写入端，再比湖层

T37 的经验是，引擎和存储的成本混在一起就分不清：RustFS 同时承载 RisingWave 的状态和落湖数据，所以湖仓组件看起来更重。因此分两个阶段。

**阶段 A：比写入端。** 所有组都写进**同一套 R 湖层**（RustFS + Lakekeeper REST catalog + rdl-compactor），只有写入程序不同。JVM 组通过 Iceberg REST catalog 接 Lakekeeper，凭据由 Lakekeeper 下发。

| 组 | 写入程序 | 提交方式 | 说明 |
|---|---|---|---|
| `a-rdl` | **`rdl ingest`**：新写的 Rust 程序，从 Kafka 协议读，用 iceberg-rust 追加写 | 按间隔 `fast_append` | 资源最少的候选。复用 `rdl-loader` 已有的 Parquet 写入和事务代码，见 4.1 |
| `a-rw` | RisingWave v3.1.2，`CREATE SINK ... FROM source`，不做转换 | `commit_checkpoint_interval` × 检查点 | R 栈已有的入湖路径 |
| `a-arroyo` | Arroyo 0.16 Iceberg sink | 检查点提交 | **有条件参加**：上游 PR ArroyoSystems/arroyo#1247 合并并发布后才参加，或者改用固定凭据（不走临时凭据）。否则跳过 |
| `a-flink` | Flink 2.3.1 + Iceberg 1.12.0 `FlinkSink`（REST catalog） | 每次检查点提交 | 银行最常见的做法 |
| `a-kc` | Kafka Connect（Apache Kafka 4.3.2）+ Iceberg Kafka Connect sink 1.12.0 | `iceberg.control.commit.interval-ms` | Iceberg 官方的纯入湖方案。Maven Central 只发布了 `iceberg-kafka-connect` jar，没有可运行的 runtime 包，需要用固定版本的构建镜像从 1.12.0 源码构建 |
| `a-spark` | Spark 4.1.4 Structured Streaming | `trigger(processingTime)` | 只跑 F10 和 F60（微批做不到 1 秒提交） |

**阶段 B：比湖层。** 阶段 A 中资源最少的 JVM 写入程序，再写一遍 **J 湖层**（MinIO + Hive Metastore + Postgres）。和 `a-*` 同一程序写 R 湖层的结果对比，得出湖层本身的差别：

| 组 | 写入程序 | 湖层 | 合并 | 查询 |
|---|---|---|---|---|
| `b-j` | 阶段 A 中最好的 JVM 写入程序 | MinIO + HMS | Spark `rewrite_data_files` 定时作业。Iceberg 1.12 的 Flink 表维护功能如果可用，Flink 组改用它，任务中先核实 | Spark SQL |
| `b-r` | 同上 | RustFS + Lakekeeper | rdl-compactor | DataFusion（`rdl sql`） |
| `b-r-rdl` | `rdl ingest` | RustFS + Lakekeeper | rdl-compactor | DataFusion |

`b-r-rdl` 对比 `b-j`，就是“全 Rust 链路 vs 银行现在常用的 JVM 链路”，这是最终要回答的问题。

### 3.2 不参加的方案

| 方案 | 不参加的原因 |
|---|---|
| Redpanda Iceberg Topics（消息队列直接写 Iceberg） | 需要企业版许可（新集群有 30 天试用）。是否用试用许可做一组参考，由开发者决定，见第 8 节 |
| 云上托管服务（Confluent Tableflow、Cloudflare Pipelines 等） | 要花钱，并且不能在同一台机器上限定 CPU；放到 M10 企业对标里考虑 |
| Paimon、Fluss 等其他表格式 | 本项目只用 Iceberg |

## 4. R 组的实现

### 4.1 `rdl ingest`（新功能）

- **定位：** 纯入湖，不做流计算。读一个主题，按 `--commit-interval` 攒批，写 Parquet，`fast_append` 提交；提交成功后再提交消费位点。
- **交付语义：** 至少一次。位点与 Iceberg 快照的对应关系写进快照摘要（例如 `rdl.kafka.offsets`）。重启时从快照摘要恢复位点，所以 Iceberg 里**不会重复**；即使 Kafka 位点提交失败，也能从快照摘要恢复。正确性检查要验证这一点（见 5.3）。
- **复用：** `rdl-loader` 已经有 `ParquetWriterBuilder`、`DataFileWriterBuilder`、`Transaction` 和 `fast_append`，以及 `rdl-catalog` 的 REST 连接。
- **新依赖：** 需要一个 Kafka 客户端。
  - 优先考虑纯 Rust 实现，例如 `rskafka`；
  - `rdkafka` 依赖 librdkafka 的 C 代码，在 windows-gnu 上可能编译不过，按 AGENTS.md 规则可以改在 rdl-dev2 上编译；
  - 任务卡里要求代理比较两者并说明理由。
- **范围：** 单主题、单表、只追加；带 schema 的 JSON 或 Avro 输入（与 T37 契约一致）；不做转换。

### 4.2 RisingWave

`CREATE SOURCE` 加 `CREATE SINK ... WITH (type = 'append-only')`，状态很少。这一组用来回答一个问题：只入湖、不做转换时，RisingWave 的固定开销有多大。

### 4.3 合并与快照过期

- **合并：** 各组的湖都要配合并：R 湖层用 rdl-compactor，J 湖层用 Spark 作业。合并的 CPU 计入总成本，**不能只看写入**。
- **快照过期：** F1 一天会产生约 86,400 个快照，所以**必须做快照过期**。
  - iceberg-rust 0.11 和 rdl-compactor 现在是否支持过期快照，还没有核实。不支持的话，这是 R 栈的一个缺口，可行性验证（T52）要先查清楚；
  - J 湖层用 Spark 的 `expire_snapshots`。

## 5. 测量

### 5.1 新鲜度（主指标）

- **探针：** 发生器每秒插入一条探针事件，带唯一 `txn_id` 和发送时间 `t_send`。
- **何时算“可查”：** 一条独立的检查进程每 500 毫秒读一次表的当前快照，找到探针的那一刻记为 `t_visible`。
  - 读当前快照时，按快照摘要里的新增文件只读新文件，减小检查本身的开销；
  - R 湖层用 iceberg-rust 读，J 湖层用 Iceberg Java 读，检查进程放在压测侧的 CPU 上。
- **记录：** `t_visible - t_send` 的 p50、p99、最大值和超时数（超时阈值为达标线的 3 倍）。
- **辅助：** 快照提交时间减去事件时间，用来区分“提交慢”和“提交后看不到”。

### 5.2 吞吐与资源

- **吞吐：** 实际发送速率不低于目标的 99%；测量结束时消费积压不超过 2 个提交间隔的数据量。
- **资源：** cgroup v2 每秒采样，按组件分开记：写入程序、存储、目录（含 Postgres）、合并、查询。
  - 记录 CPU 平均值和峰值，内存中位数和峰值；
  - 记录每 1,000 事件/秒的整栈 CPU 和内存；
  - 再记一次空闲内存和冷启动时间（与 T37 第 3 步相同）。
- **对象存储的请求：** 按操作类型（PUT、GET、LIST、DELETE）统计次数和字节数。R 湖层从 RustFS 指标取，J 湖层从 MinIO 指标取。小对象请求是 RustFS 已知的弱点（T20），要单独列出。

### 5.3 正确性

- **停发并排空后**，按 `txn_id` 与发生器的记录逐行比对：缺失数、重复数和内容不一致数都必须为 0。
- **故障注入：** 每组在 F10 × 1,000/秒下做一次，测量期第 300 秒杀掉写入进程，等 10 秒再重启。
  - 至少一次语义的组允许出现重复，但要计数并写进报告；
  - 宣称精确一次的组（Flink、Kafka Connect、`rdl ingest`）不允许有重复。

### 5.4 文件、元数据与合并

每 60 秒记录一次：

- 数据文件数、平均文件大小；
- 快照数、`metadata.json` 大小；
- manifest 数和 manifest list 大小。

1 小时浸泡要回答两个问题：

1. 合并跟得上吗？目标是活跃分区里的小文件数始终不超过 N（N 在任务卡中定），统计合并的 CPU 秒数和每 GB 的合并成本；
2. 快照过期后，元数据大小能不能保持稳定？

### 5.5 刚入湖数据的查询

浸泡期间，每 60 秒在写入方所在的湖层上执行 3 条查询，记录耗时：

| 查询 | 内容 | 看什么 |
|---|---|---|
| Q1 | 最近 5 分钟的笔数和金额合计 | 刚写入的小文件扫得快不快 |
| Q2 | 当天按 `merchant_id` 聚合的前 20 名 | 小文件多时的扫描和聚合 |
| Q3 | 某个账户当天的全部交易 | 点查，看分区裁剪和统计信息 |

R 湖层用 `rdl sql`（DataFusion），J 湖层用 Spark SQL（与 T29 的 J 组相同）。查询结果与参考数据比对，必须一致。

## 6. 达标判定与结论形式

某一档**可持续**的条件：

1. 实际速率达到目标的 99%，消费积压有界；
2. 新鲜度 p99 不超过该档的达标线；
3. 正确性全部为 0；
4. 测量期间没有组件被 OOM 杀掉。

结论按“新鲜度档位 × 速率”出一张表：每格列出所有可持续的组，按整栈 CPU（核）排序，同时给出内存和 Q1–Q3 的耗时。

- “R 栈资源最少”只在下列情况成立：在 **F10 和 F60** 的主要速率档上，`b-r-rdl` 或 `a-rdl` 的整栈 CPU 和内存都低于所有 JVM 组，且 Q1–Q3 不慢于 `b-j`。
- 如果只有部分档位成立，按档位如实写出；不能用一档的结果概括全部。

## 7. 环境

- **CPU：** 与 T37 相同，被测栈固定在 2 个物理核上，发生器、检查进程和查询放在另外 2 个物理核上。
- **内存：** 各组整栈的内存上限相同（具体数值在任务卡中定，不含消息队列）。
- **消息队列：** 所有组都用 Redpanda v26.3.2（不开企业功能），单主题、分区数在任务卡中定，各组相同。
- **机器：** rdl-dev3（8 vCPU）2026-12-20 删除，正式运行需要另找 8 vCPU 的机器。开发和冒烟放在 rdl-dev2。见第 8 节问题 1。

## 8. 需要开发者决定的问题

1. **正式运行的机器：** rdl-dev3 到期后，是续用一台同规格的云主机，还是在 rdl-dev（4 核 N100）上用缩小版运行？后者只能和同一台机器上的结果比较。
2. **Redpanda Iceberg Topics：** 要不要用 30 天试用许可加一个参考组？它可能是资源最少的对手。但它属于企业功能，结果能否公开要先看许可条款。
3. **`rdl ingest`：** 这是一个新功能，也是 R 栈能否在资源上胜出的关键。要不要把它做成正式功能，而不只是基准里的一个组？做成正式功能的话，`rdl up` 可以直接从 Kafka 入湖。
4. **优先级：** 与 T46/T47（ERP）谁先？两者都在 rdl-dev2 上开发，会抢机器。建议先做 T46（已写卡）。本设计的可行性验证（T52）不依赖 T46，可以和 T46 错开时间进行。

## 9. 任务拆分（草案）

| 任务 | 内容 | 前置 | 机器 |
|---|---|---|---|
| T52 可行性验证 | 不写新功能，只验证： ① Lakekeeper + RustFS 每秒提交一次、持续 1 小时，提交是否稳定，延迟多少； ② iceberg-rust 0.11 和 rdl-compactor 能否过期快照； ③ Iceberg Java 能否通过 REST catalog 和 Lakekeeper 下发的凭据写入 RustFS； ④ Kafka Connect Iceberg sink 1.12.0 能否用固定版本镜像构建并跑通 | 开发者确认第 8 节 | rdl-dev2 |
| T53 `rdl ingest` 与测量程序 | `rdl ingest`、新鲜度检查进程、文件和元数据采样、对象存储请求统计；`a-rdl`、`a-rw` 冒烟 | T52 | rdl-dev2 |
| T54 JVM 对照组 | `a-flink`、`a-kc`、`a-spark` 和 `b-j`（含 Spark 合并与快照过期作业），冒烟 | T52（可与 T53 并行） | rdl-dev2 |
| T55 正式运行与报告 | 阶段 A、阶段 B、1 小时浸泡、故障注入、图表、报告；上游 issue 草稿 | T53、T54 | 第 8 节问题 1 确定的机器 |

## 10. 风险

| 风险 | 影响 | 应对 |
|---|---|---|
| RustFS 小对象请求的 CPU 偏高（T20），持续流量下内存回收不及时（T37） | F1 下 R 湖层可能比 MinIO 更重 | 阶段 B 单独量化湖层；RustFS 的内存按 T37 修订 2 的经验给足 |
| Lakekeeper 每秒提交一次可能成为瓶颈 | F1 不达标 | T52 先测；属于上游问题的，起草 issue |
| iceberg-rust 或 rdl-compactor 不能过期快照 | 浸泡中元数据持续增长 | T52 先查；不支持就写进 T47 一类的补缺口卡 |
| `rdl ingest` 是新代码 | 正确性风险 | 故障注入和逐行比对，与 T37 同样严格 |
| JVM 组配置不当，结果有失公平 | 结论不可信 | 每个 JVM 组都给出“默认”和“调优”两套配置，参数和来源写进报告；调优参考官方文档 |
| 与 T37 一样，2 个物理核对 JVM 不利 | 结论被质疑 | 报告里写明这是“小规模、资源受限”下的结论；条件允许时，在 4 个物理核上补跑一档 |

## 11. 来源

- Redpanda Iceberg Topics 需要企业许可：<https://docs.redpanda.com/current/manage/iceberg/about-iceberg-topics>；许可与 30 天试用：<https://docs.redpanda.com/docs/get-started/licenses/>
- Iceberg Kafka Connect 文档（需自行构建 runtime 包）：<https://iceberg.apache.org/docs/1.9.0/kafka-connect/>；Maven Central 上只有 `org.apache.iceberg:iceberg-kafka-connect`（最新 1.12.0），没有 `iceberg-kafka-connect-runtime`（2026-12-13 查询）
- Arroyo 被 Cloudflare 收购后仍保持开源：<https://blog.cloudflare.com/cloudflare-acquires-arroyo-pipelines-streaming-ingestion-beta/>；仓库最近一次提交在 2026-12-11，最新版本 v0.16.0（2026-11-17）
- 本项目数据：T29、T38（批量）、T37（实时）、T20/T23（RustFS），以及 ERP.md 第 10 节的规模来源
