# T33 实时反欺诈基准：公共部分（发生器、判定服务、特征契约、结果格式）

- **里程碑：** M9（行业场景基准）
- **前置任务：** 无（T14 基准框架、T29 的 `--workload` 机制已合并）
- **范围：**
  - `crates/rdl-fraud/`（新增库 crate）：事件模型、数据源（自带合成、Sparkov 回放、IBM AML 回放）、特征契约、规则与评分、判定服务、压测发生器、一致性检查；
  - `crates/rdl-cli/src/bench.rs`、`crates/rdl-cli/src/main.rs` 中新增 `rdl bench fraud` 子命令的部分，`crates/rdl-cli/Cargo.toml`；
  - `crates/rdl-bench/`：只做两件事：让 cgroup 采样器和结果写出可以被 `rdl-fraud` 复用，以及在 `rdl bench report` 中识别 fraud 结果目录（图表留给 T37）；
  - `bench/fraud/`（新增）：公共 compose（Redpanda、Redis，以及仅用于 B 对照的 Apache Kafka）、特征契约文档、模型训练脚本、profile；
  - 根目录 `Cargo.toml`、`Cargo.lock`，`versions.lock`（新增 Redpanda、Redis、Kafka 镜像，以及新增 crate）；
  - `AGENTS.md` 中“仅手动运行的集成测试”列表；`docs/reports/T33.md`。
- **性质：** 新功能。不改动 TPC-H、bank 负载和 `deploy/` 的现有行为。

## 背景

开工前先读 `docs/FRAUD.md`，它是 T33–T37 的设计。本卡与设计冲突时以本卡为准，并在报告中指出。

开发者已确定（2026-12-08/09）：
- 交易**同步**等待判定结果再放行（W1）；反洗钱（W2）为异步告警；
- 消息队列：主对比全部用 Redpanda；JVM 侧另加 Apache Kafka 作整栈对照；
- JVM 基线同时有 Spark Structured Streaming（T35）和 Flink（T36）；
- 开发、冒烟和正式结果都在测试机 `rdl-dev2` 上跑（见 AGENTS.md）。

本卡只做**与引擎无关的公共部分**。各引擎的特征计算由 T34（RisingWave）、T35（Spark）、T36（Flink）实现，它们都依赖本卡定义的契约。所以本卡最重要的产出是**契约要写清楚、可测试**，让三张卡可以并行开发而结果逐值一致。

## 第 1 步：事件模型与数据源

`rdl-fraud` 中定义两种事件，序列化为 JSON 写入消息队列。字段名、类型和单位写进 `bench/fraud/CONTRACT.md`，各引擎按它解析：

- **W1 交易事件 `txn`：** `txn_id`、`event_time`（毫秒时间戳）、`account_id`、`merchant_id`、`category`、`amount_cents`（整数，单位为分，避免浮点）、`city_id`、`device_id`、`channel`。
- **W2 转账事件 `transfer`：** `transfer_id`、`event_time`、`from_account`、`to_account`、`from_bank`、`to_bank`、`amount_cents`、`currency`、`payment_format`。

三种数据源，都输出同样的事件序列，并另写一份带标签的结果文件（标签不进消息队列）：

1. **自带合成（`synthetic`）：** 按设计“压测发生器”一节生成，100 万账户、5 万商户、长尾活跃度、泊松到达，注入连刷、试卡、盗刷、异地四类欺诈。固定种子，同种子逐条相同。冒烟和放大规模都用它。
2. **Sparkov 回放（`sparkov`）：** 读开发者放在 `rdl-dev2:~/datasets/sparkov/` 的 CSV，映射到 `txn`（持卡人编号作 `account_id`，商户、类别、金额、经纬度映射为城市格网等），按原始时间顺序回放。
3. **IBM AML 回放（`ibm-aml`）：** 读 `rdl-dev2:~/datasets/ibm-aml/` 的 HI-Small（冒烟）和 HI-Medium（正式），映射到 `transfer`。

回放规则：
- 时间按比例压缩到目标 TPS，`event_time` 同步改写，相对顺序不变；
- ID 原样保留（转成整数时用确定性映射并记录映射方式）；
- 数据集文件只读，不复制进仓库，不提交任何数据。

**许可证核实：** 开工时在数据集原页面核实 Sparkov、IBM AML 的许可证，把页面链接和许可证名称写进报告。若许可证不允许用于基准测试，停下汇报。

## 第 2 步：特征契约（`bench/fraud/CONTRACT.md`）

三个引擎都只计算**分桶聚合**，窗口合并由判定服务完成（设计“特征契约”一节）。契约必须写到可以直接照着实现：

- **W1 分桶表 `w1_bucket`**，键为 `(account_id, bucket_start)`，`bucket_start = event_time - event_time % 10000`：
  - `cnt`、`sum_cents`、`max_cents`、`small_cnt`（`amount_cents <= 100` 的笔数）、`last_event_time`、`last_city_id`（`last_event_time` 那一笔的城市；同一毫秒有多笔时取 `txn_id` 最大的那笔）。
- **W1 日去重表 `w1_day_merchants`**，键为 `(account_id, day)`：`distinct_merchants`，精确去重。
- **W2 分桶表 `w2_bucket`**，键为 `(account_id, hour_start)`，每个账户分转出、转入两个方向：`out_cnt`、`out_cents`、`in_cnt`、`in_cents`。
- **W2 日去重表 `w2_day_counterparties`**，键为 `(account_id, day)`：`distinct_senders`、`distinct_receivers`，精确去重。
- **W2 告警 `w2_alert`**，由引擎直接产出，写入消息队列的 `alerts` 主题，键为 `(account_id, day, rule)`。**每个键只产出一次**，在条件**第一次成立时**立即产出，不能等窗口关闭：
  - `fan_in`：当日 `distinct_senders >= 10`；
  - `fan_out`：当日 `distinct_receivers >= 10`；
  - `structuring`：当日金额在 `[9000_00, 10000_00)` 分之间的转出笔数 `>= 3`。

  告警消息带 `trigger_event_time`（使条件成立的那笔事件的事件时间）。阈值写进 profile，测试和正式运行用同一组。
- **水位线与乱序：** 允许 2 秒乱序；晚于水位线的事件丢弃并计数，各引擎都要报告丢弃数（正常情况下应为 0，因为发生器不产生超过 2 秒的乱序）。
- **Redis 存储格式**（R/redis、J、F 共用）：
  - `w1_bucket` 存为哈希 `w1:{account_id}:{bucket_start}`，TTL 为 4200 秒；
  - `w1_day_merchants` 存为字符串 `w1d:{account_id}:{day}`，TTL 为 2 天。
  - 写入用 upsert，值为该桶的最新完整聚合（不是增量）。
- **R/direct 的查询方式：** 判定服务用 PG 协议查 RisingWave 物化视图，SQL 写进契约，并使用预编译语句。

契约中再附一个**参考实现**：`rdl-fraud` 内用纯 Rust 对一个有限事件序列计算全部分桶和告警（离线、单线程）。它就是一致性检查的“标准答案”。

## 第 3 步：判定服务

- `rdl bench fraud serve`：axum HTTP 服务，`POST /decide` 接收一笔 `txn`。
  1. 查特征：最近 6、60、360 个 10 秒桶，加当天的去重商户数；
  2. 合并成窗口特征，加上启动时载入内存的长期画像（30 天均额、常用设备、常用城市，由参考实现从历史数据离线算出，存为文件）；
  3. 按设计“W1 规则与评分”一节的规则和评分模型判定；
  4. 把交易事件和判定结果写入消息队列（交易写 `txn` 主题，判定写 `decisions` 主题，异步发送，不等确认）；
  5. 返回 `approve | decline | review`、命中的规则、分数、所用特征的桶时间范围。
- **特征存储后端**可切换：`--feature-store redis://...` 或 `--feature-store pg://...`（RisingWave）。两个后端实现同一个 trait，单元测试用内存假实现。
- **评分模型：**
  - `bench/fraud/model/train.py` 在 Sparkov 训练集上训练 XGBoost，导出 XGBoost JSON。在固定版本的 Python 容器里运行（镜像 digest 和依赖版本固定），不在宿主机装 Python 包。
  - Rust 侧自己实现 XGBoost JSON 树模型的推理（纯 Rust，不引入 C/C++ 推理库）。
  - 用测试集上 1000 条样本对比 Python 的预测值，差值不超过 1e-6。
  - 没有模型文件时，退回到权重写死在代码里的逻辑回归（仅冒烟用）。
- 服务自身指标：每个请求在特征查询、打分、写消息队列三段各花了多少时间，用 HdrHistogram 记录，结束时写进结果目录。

## 第 4 步：压测发生器

- `rdl bench fraud load --rate <TPS> --duration <s> --warmup <s> --source synthetic|sparkov|ibm-aml`
- **W1：** 开环定速，按预定发送时间计算时延（避免协调遗漏），HdrHistogram 记录 p50/p95/p99/p99.9/max。超出时延上限的请求不重试、不丢弃，照实记录。
- **W2：** 发生器直接把 `transfer` 事件写入消息队列，同时消费 `alerts` 主题，计算告警时延 = 告警到达时间 − `trigger_event_time` 对应事件的实际发送时间。
- **新鲜度探针（W1）：** 1000 个保留账户，每秒对其中一个发一笔交易（经判定服务，以和真实路径相同的方式进入消息队列），然后以 5 毫秒间隔点查该账户当前桶的 `cnt`，直到看到加 1，记录时差。探针账户不计入业务时延统计。
- **连刷检出：** 对注入的连刷，按判定结果中“所用特征的桶范围”统计判定时看到了前面几笔，输出检出率和漏放笔数。
- 发生器和判定服务用 `taskset` 固定在与被测栈不同的 CPU 上（由 profile 给出 CPU 列表），在报告中写明。

## 第 5 步：一致性检查

- `rdl bench fraud check --results <dir>`：发生器停止并等消费追平后，从特征存储（Redis 或 RisingWave）导出全部分桶和去重表，从 `alerts` 主题导出全部告警，与参考实现逐行比较。任何不一致都是 MISMATCH，列出前 20 行差异。
- **离线判定一致性：** 先灌完全部事件、等特征稳定，再对一份固定的 1 万笔交易逐笔判定，判定结果必须与参考实现完全一致。

## 第 6 步：`rdl bench fraud` 运行骨架与结果格式

- `rdl bench fraud run --group <组名> --workload w1|w2 --source ... --rates 500,1000,...`，按档位依次运行：启动该组的 compose、等就绪、预热、测量、检查、清理。
  - 各引擎组的 compose 和启动脚本由 T34–T36 提供，本卡提供挂接点：每组在 `bench/fraud/groups/<组名>/` 下提供 `compose.yaml` 和 `group.toml`（描述服务、就绪检查、特征存储后端、cpuset）。
  - 本卡自带一个 `ref` 组：不跑任何引擎，由一个 Rust 进程用参考实现消费消息队列并写 Redis。它用来端到端验证发生器、服务和检查器，也是时延的下限参考。
- **结果目录：** 沿用 T14 的 `manifest.json` 和 `resources.csv`，新增：
  - `fraud_latency.csv`（每档每组的判定时延分位数）
  - `fraud_freshness.csv`
  - `fraud_detection.csv`
  - `fraud_alerts.csv`（W2）
  - `fraud_throughput.csv`
  - HdrHistogram 原始日志
- **profile：** `bench/fraud/profiles/rdl-dev2.toml`，写明 CPU 划分（被测栈与压测各用哪些 CPU）、各组件内存上限、档位、预热和测量时长、W2 阈值。默认值按 `rdl-dev2` 当前 4 vCPU 设定，并预留 8 vCPU 的划分方案。

## 第 7 步：测试

- **单元测试：**
  - 参考实现的分桶、去重和告警语义，包括“只产出一次”“首次成立时产出”“乱序在 2 秒以内”；
  - 窗口合并；
  - 规则；
  - XGBoost 推理与 Python 预测值的一致性（用一个提交进仓库的小模型和小样本）；
  - 数据源映射，用每个数据集各 20 行的**手工构造**样例，不复制真实数据集内容；
  - 发生器的定速与时延计算，用模拟时钟测。
- **集成测试 `it_fraud_ref`：** 在 `rdl-dev2` 上，锁内运行。用 `ref` 组、`synthetic` 数据源，W1 跑 500 TPS × 60 秒，W2 跑 1000 事件/秒 × 60 秒，一致性检查全部 MATCH。标 `#[ignore]`，加入 AGENTS.md 的手动测试列表。

## 验收

| 项 | 方式 | 通过条件 |
| --- | --- | --- |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过；TPC-H 与 bank 现有测试不受影响 |
| 契约 | `bench/fraud/CONTRACT.md` | 三张引擎卡的代理不看本卡代码、只看契约就能实现；字段、类型、单位、键、TTL、告警语义都写明 |
| 模型推理 | 单元测试 | 与 Python 预测值差值 ≤ 1e-6 |
| 端到端 | `rdl-dev2` 上锁内运行 `it_fraud_ref` | W1、W2 一致性全部 MATCH；输出时延、新鲜度、告警时延；附占锁时长 |
| 数据集 | 用开发者下载的 Sparkov、IBM AML HI-Small 各回放 60 秒 | 能解析、能映射；报告中附映射说明和许可证核实结果。开发者尚未下载时写“未验证” |

## 停止规则

- 数据集许可证不允许用于基准测试：停下汇报，不使用该数据集。
- 契约中某项语义（例如“首次成立时产出、只产出一次”的告警）你判断三个引擎中有任何一个无法精确实现：停下汇报，附理由，不要自行改成近似语义。
- 需要在 `rdl-dev2` 宿主机上安装系统软件包（Docker、Rust 已装好）：停下询问开发者。

## 交付

一个 PR，分支 `task/T33-fraud-harness`，报告 `docs/reports/T33.md`（按 `docs/tasks/_REPORT_TEMPLATE.md`）。报告必须包括：契约摘要、模型训练参数和测试集指标（只作记录，不评价模型）、数据源映射说明、许可证核实结果、`it_fraud_ref` 输出摘要、新增依赖及理由。
