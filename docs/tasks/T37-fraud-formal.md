# T37 实时反欺诈基准：正式运行与报告

- **里程碑：** M9 行业场景基准（设计见 `docs/FRAUD.md`）
- **前置任务：** T33（含数据集后续 #43）、T34（#44）、T35、T36（#40）全部合并到 main。
- **机器：** 测试机 `rdl-dev3`（8 vCPU = 4 物理核 × 2 线程，32 GB）。被测栈 cpuset `0,1,4,5`（2 个物理核），发生器、判定服务等压测侧 `2,3,6,7`，profile `bench/fraud/profiles/rdl-dev3.toml`。
- **期限：** `rdl-dev3` 在 **2026-12-20** 删除。所有正式运行在 **2026-12-19 前**跑完，原始结果在 PR 合并前完整归档到 `rdl-dev:/mnt/nas/rustdatalake/T37/`。机器删除后无法补跑，所以要一次跑全，见“时间预算与优先级”。
- **可以改动：**
  - `crates/rdl-bench/` 中 fraud 报告与图表部分；
  - `crates/rdl-fraud/` 中的运行编排（逐档推进、可持续判定、断点续跑），不改契约、发生器、检查器的语义；
  - `bench/fraud/profiles/rdl-dev3.toml` 中 RisingWave 调优组的 barrier / checkpoint 两项（只在第 0 步按规则改）；
  - `docs/reports/T37.md`；
  - `results/fraud/` 下的汇总 CSV 和 SVG 图表（不提交原始结果）。
- **不能改动：** `bench/fraud/CONTRACT.md`、各引擎的作业代码和 SQL、除上面两项以外的任何组配置。发现引擎实现的缺陷时停下汇报，不要在本卡里修。

## 背景

T33–T36 已经实现并冒烟了 9 个组：

| 组 | 引擎 / 特征存储 | 冒烟机器 |
| --- | --- | --- |
| `r-direct-default`、`r-direct-tuned`、`r-redis` | RisingWave v3.1.2；PG 点查 / Redis | `rdl-dev2`（被测栈 1 个物理核） |
| `j-default`、`j-tuned`、`j-tuned-kafka` | Spark 4.1.4 Structured Streaming；Redis | `rdl-dev2` 与 `rdl-dev3` |
| `f-default`、`f-tuned`、`f-tuned-kafka` | Flink 2.3.1；Redis | `rdl-dev3` |

开工前读：
- `docs/FRAUD.md` 的“测量指标”“运行”两节；
- `bench/fraud/CONTRACT.md`；
- `docs/reports/T34.md`、`T35.md`、`T36.md` 的冒烟结论，尤其是：
  - `r-redis` 的新鲜度受 Redis sink 只在 checkpoint 时写出的限制；
  - `r-direct-*` 的点查上限；
  - Spark 新鲜度约等于 1.5 倍微批耗时；
  - Flink 告警是 `AT_LEAST_ONCE`。

## 第 0 步：RisingWave 调优参数在 `rdl-dev3` 上重新标定（最多 1.5 小时）

T34 的 `barrier_interval_ms = 250`、`checkpoint_frequency = 4` 是在 `rdl-dev2` 单物理核上选的：当时 100 ms barrier 会排队。而 Spark 和 Flink 的调优参数是在 `rdl-dev3` 上验证的。为了让三个引擎的调优组都在同一台机器上标定，只对 RisingWave 的这两项做一次预先约定的小范围标定：

- **候选：**

  | 编号 | `barrier_interval_ms` | `checkpoint_frequency` |
  | --- | ---: | ---: |
  | A | 250 | 4（T34 现值） |
  | B | 250 | 1 |
  | C | 100 | 1 |

- **负载：** `r-redis`，W1，synthetic，1000 TPS，预热 60 秒、测量 180 秒，每个候选跑一次。
- **选定规则（事先约定，不能事后改）：** 在“一致性 MATCH、离线判定 MATCH、判定时延 p99 ≤ 100 ms”的候选中，选新鲜度 p99 最小的一个。没有候选满足时用 A。
- 选中的值写进 `rdl-dev3.toml`，`r-direct-tuned` 和 `r-redis` 同时使用。其余参数（并行度、缓存切分、索引视图）不动。
- 三次标定的完整结果写进报告，原始输出同样归档。其他引擎不做标定。

## 第 1 步：正式运行（合成数据）

对 9 个组、W1 和 W2 两种负载，逐档运行：

- **档位：** 500、1000、2000、5000、10000（W1 为 TPS，W2 为事件/秒）。每档预热 300 秒，测量 600 秒。
- **逐档推进：** 某档不满足可持续条件后，记录这一档的完整结果，然后**不再跑更高的档位**。
- **可持续条件：**
  - **W1（同 FRAUD.md）：**
    - 判定时延 p99 ≤ 100 ms；
    - 特征新鲜度 p99 ≤ 2 s；
    - 消费滞后不持续增长：实际发送速率 ≥ 目标的 99%，且停发后排空时间（`settle_secs`）≤ 30 秒。
  - **W2（本卡定义）：**
    - 实际发送速率 ≥ 目标的 99%；
    - 停发后排空时间 ≤ 30 秒；
    - 告警时延 p99 ≤ 10 秒。
- **正确性：** 每档都要求一致性 MATCH，W1 还要求离线判定 MATCH。可持续档位出现 MISMATCH 时，按停止规则处理。过载档位因迟到产生的差异（`ref_late > 0`）照实记为 `LATE`，不算缺陷。
- **组间清理：** 每档结束 `down -v`，并清空消息队列和 Redis（harness 已有）。
- **运行编排：** 用 `rdl bench fraud run`，每个组、每种负载、每个档位单独一个输出目录。脚本要能断点续跑：已完成的档位不重跑。无人值守运行时整段放在锁内，锁内最后一步清理。
- **Flink 恢复：** 从 Flink 指标中记录每档的 `restored` 次数。出现恢复的档位，告警一致性单独标注（`AT_LEAST_ONCE` 可能重发）。
- **独占机器：** 正式运行期间，`rdl-dev3` 上不能有其他编译、测试或基准任务，否则时延会被干扰。开跑前确认没有别的代理在用这台机器（`pgrep -af "cargo|rustc|rdl bench|docker compose"`），并在报告中写明运行窗口。

## 第 2 步：数据集回放（只验证一致性和时延，不比较检出率）

对 `r-redis`、`r-direct-tuned`、`j-tuned`、`f-tuned` 四个组各跑两次：

- Sparkov W1 @ 500，预热 60 秒、测量 300 秒；
- IBM AML HI-Small W2 @ 1000，预热 60 秒、测量 300 秒。

用 T33 数据集后续（#43）修好的回放逻辑，实际速率应等于目标值。Sparkov 回放压缩了时间，规则命中率不可比（见 T33 报告），所以只比较一致性和时延。

## 第 3 步：落湖、冷启动与空闲内存

- **落湖：** 每个组在 W1 1000 档测量结束后，核对 Iceberg 中 `txn`、`decisions` 的行数与发生器发出的笔数一致。W2 同理核对 `transfer`。
- **冷启动与空闲内存：** 沿用 T14 的口径，每个组测一次：从 `docker compose up` 到就绪的时间，以及就绪后空闲 60 秒的内存。

## 第 4 步：报告与图表

`rdl bench report` 对 fraud 结果目录生成以下图表（SVG，与现有 TPC-H 图表风格一致），放进 `results/fraud/`：

1. 各组 W1 判定时延分布（p50 / p95 / p99 / p99.9，按档位）；
2. 各组特征新鲜度（p50 / p99，按档位）；
3. 最大可持续吞吐（W1、W2 各一张）；
4. 每 1000 TPS 的 CPU 核数和内存（引擎单独一项；整栈含消息队列、湖仓组件）；
5. W2 告警时延；
6. 连刷检出率：判定时看到前序笔数的比例，随新鲜度变化。

`docs/reports/T37.md` 必须包括：
- 机器规格、cpuset、运行窗口；
- 第 0 步的标定结果与选定值；
- 每组每档的完整表格；
- 最大可持续吞吐；
- 资源折算；
- 新鲜度对检出率的影响；
- 数据集回放结果；
- 落湖与冷启动；
- Flink 恢复情况；
- 结论与局限。

**结论写法要求：**
- 先列事实，再给解读。
- 同时给出“引擎对比”（只算引擎）和“整栈对比”（含 Redis、消息队列、湖仓）。
- 写明这是单机、2 物理核被测栈、合成数据加两个公开数据集的结果，不外推到集群规模。
- 结果只作内部参考，不公开发布。

## 时间预算与优先级

每档约 15 分钟加起停约 3 分钟。理论上最多 9 组 × 2 负载 × 5 档 = 90 档（约 27 小时），实际会因为逐档推进少很多（冒烟显示 `j-default`、`r-direct-default` 在低档位就不可持续）。如果时间不够，按以下顺序跑，后面的可以只跑到 2000 档：

1. `r-redis`、`f-tuned`、`j-tuned`、`r-direct-tuned`；
2. `f-default`、`j-default`、`r-direct-default`；
3. `f-tuned-kafka`、`j-tuned-kafka`；
4. 第 2、3 步。

每天在报告草稿里更新进度。**2026-12-17 时如果预计跑不完，停下来汇报**，由开发者决定延期机器还是裁剪范围。

## 验收

| 项 | 标准 |
| --- | --- |
| 第 0 步 | 3 个候选都跑完，按规则选定，写进 profile 和报告 |
| 正式运行 | 9 组 × W1、W2 按逐档推进跑完，或在报告中写明因时间裁剪了哪些（须经开发者同意） |
| 正确性 | 所有可持续档位一致性 MATCH，W1 离线判定 MATCH |
| 数据集回放、落湖、冷启动 | 按第 2、3 步完成 |
| 图表与报告 | 第 4 步的 6 张图和报告章节齐全 |
| 原始结果 | 全部归档到 NAS，报告中逐项写明路径；`rdl-dev3` 删除前完成 |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` 通过 |

## 停止规则

- 可持续档位出现一致性 MISMATCH（不是迟到造成的）：停下，保留现场输出，汇报是哪个组、哪张表、差异样例。
- 某组在 500 档就起不来，或作业反复崩溃：记录后跳过该组继续其他组，报告中写明，不要改它的配置。
- 机器、Docker 或磁盘故障导致结果作废：重跑受影响的档位，报告中写明。
- 2026-12-17 预计跑不完：停下汇报。

## 交付

- 一个 PR，分支 `task/T37-fraud-formal`，报告 `docs/reports/T37.md`，图表和汇总 CSV 在 `results/fraud/`。
- 原始结果在 `rdl-dev:/mnt/nas/rustdatalake/T37/`。
