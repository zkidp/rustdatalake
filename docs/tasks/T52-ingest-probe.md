# T52 实时入湖：可行性验证

- **状态：** 已写卡，开发者确认后派发（2026-12-13）。
- **里程碑：** M12（实时入湖，设计见 `docs/INGEST.md`，v2）。
- **前置任务：** 无。设计第 8 节的问题已由开发者在 2026-12-13 确定：Redpanda Iceberg Topics 不参加；`rdl ingest` 做成正式子命令；执行顺序为 T46、T52 → T47 → T53、T54 → T55。
- **机器：** 开发机 `rdl-dev2`。不得使用 `rdl-dev3`。T46 也在 `rdl-dev2` 上运行，两张卡通过 `/tmp/rdl-docker.lock` 错开时间，长时间占锁前先看锁是否空闲。
- **性质：** **只验证，不实现功能。** 本卡回答 6 个问题，结论直接决定 T53、T54 怎么做。发现缺陷只记录、起草上游 issue，修复放到后续任务。
- **可以改动：**
  - `bench/ingest/probe/`（新增）：compose 覆盖文件、Kafka Connect 构建 Dockerfile 和连接器配置、Spark/Flink 写入脚本或 SQL、采集脚本所需的配置；
  - `crates/rdl-cli/tests/it_ingest_probe.rs`（新增）及 `rdl-cli` 的 dev-dependencies；
  - `versions.lock`：**只能新增**本卡用到的镜像和 jar（JDK 构建镜像、`iceberg-aws-bundle` 等），必须固定 digest 或 sha256，不能改动已有条目；
  - `docs/reports/T52.md`、`docs/upstream/`；
  - `AGENTS.md` 的手动测试列表、`.github/workflows/ci.yml` 的 `--skip` 列表（加 `it_ingest_probe`）。
- **不能改动：** `crates/rdl-sql`、`crates/rdl-loader`、`compactor/`、`deploy/` 下已有的文件、`versions.lock` 已有条目。需要改这些地方才能继续的，记录下来，放进报告的“T53/T54 要做的事”。

## 要回答的 6 个问题

| # | 问题 | 结论给谁用 |
|---|---|---|
| ① | Lakekeeper + RustFS 每秒提交一次、持续 1 小时，同时开着 rdl-compactor，提交稳不稳？冲突多少？会不会留下没被引用的文件？ | T53（`rdl ingest` 的重试）、T55（F1 是否可跑） |
| ② | 快照过期：iceberg-rust 0.11 的 `expire_snapshots` 能否在 Lakekeeper 上使用？谁来删除不再被引用的文件？ | T53（文件清理） |
| ③ | Iceberg Java（Spark、Flink）能否通过 REST catalog 和 Lakekeeper 下发的凭据写入 RustFS？ | T54 |
| ④ | Kafka Connect Iceberg sink 1.12.0 能否用固定版本的镜像从源码构建，并在 Redpanda 上跑通？ | T54 |
| ⑤ | 怎样按桶和操作类型统计 RustFS 的请求次数和字节数？MinIO 呢？ | T53、T54 |
| ⑥ | 1,000/秒 × 每 10 秒提交一次时，rdl-compactor 的写放大有多大？ | T55 的结果解读、后续是否做分层合并 |

## 公共准备

- **环境：** 用 `rdl up`（不带 `--stream`）拉起 RustFS 1.0.7 + Lakekeeper v0.15.1 + Postgres，仓库开启临时凭据（与现有配置一致）。rdl-compactor 用 `versions.lock` 固定的 `ghcr.io/zkidp/rdl-compactor:1.1.0`，用 compose 覆盖文件以守护模式启动。
- **测试表 `ingest_probe.txn`：** 结构与 INGEST.md 2.1 相同。
  - 9 列，`event_time` 为 `timestamptz`（微秒）；
  - 按 `day(event_time)` 分区，Parquet + zstd；
  - 用 iceberg-rust 0.11 的 `TableCreation` 创建，在 `it_ingest_probe.rs` 里写。
- **测试数据：** 由测试代码按固定种子生成，复用 `rdl-fraud` 的交易结构，并转成 `timestamptz`。`event_time` 覆盖“今天”和“昨天”两个分区，确认分区写入正确。

## 步骤

### ① 每秒提交 + 并发合并（1 小时）

1. **写入：** 在 `it_ingest_probe.rs` 里用 iceberg-rust 写一个最简单的写入循环。不是 `rdl ingest`，只用于验证。
   - 每秒写 1,000 行，按分区（`PartitionKey`）写 Parquet，然后 `fast_append` 提交；
   - 每次提交用 `set_snapshot_properties` 写入摘要 `rdl.kafka.offsets`，值为累计行数，模拟位点；
   - 遇到提交冲突（HTTP 409）时，重新 `load_table`，**只重试元数据提交，不重传 Parquet**。最多重试 10 次，记录每次重试。
2. **合并：** rdl-compactor 守护模式同时运行，命令为 `rdl-compactor --target-file-size 128MB daemon --pattern "ingest_probe.*" --interval-secs 60 --min-files 20`，`--max-commit-retries` 用默认值 3（参数名以 `compactor/src/main.rs` 为准）。
3. **持续 60 分钟。** 记录：
   - 每次追加提交的耗时（p50/p99/最大）、409 次数、重试次数、最终失败次数；
   - rdl-compactor 每轮的结果（合并、跳过、提交冲突、失败），从日志统计；
   - 每 60 秒一次：快照数、`metadata.json` 大小、当天分区的数据文件数和平均大小；
   - Lakekeeper、RustFS、Postgres、rdl-compactor 的 CPU 和内存（cgroup，每秒采样）。
4. **结束后核对：**
   - 表的总行数等于写入行数，`txn_id` 没有缺失和重复；
   - **没被引用的文件：** 列出桶里该表目录下的所有对象，减去所有现存快照引用的数据文件和元数据文件，余下的数量和大小写进报告；
   - **位点恢复：** 从当前快照沿父快照往回找最近一个带 `rdl.kafka.offsets` 的快照，取出的值等于最后一次成功追加提交写入的值。当前快照是合并快照时也必须成立，测试中专门断言这一点。
5. **再做一次对照：** 关掉 rdl-compactor，跑 10 分钟，记录同样的提交耗时，用来区分“合并带来的冲突”和“目录本身的延迟”。
6. **找上限（可选，时间允许再做）：** 写入改为每 200 毫秒提交一次，跑 5 分钟，看提交耗时和冲突如何变化。

### ② 快照过期与文件清理

1. 在 ① 结束后的表上，用 iceberg-rust 0.11 的 `ExpireSnapshotsAction` 过期 10 分钟以前的快照，并在 Lakekeeper 上提交。
2. 记录：
   - Lakekeeper 是否接受（`RemoveSnapshots` 更新）；
   - 过期前后的快照数、`metadata.json` 大小；
   - 过期后上面第 4 步的位点恢复是否仍然成立。
3. **谁来删除不再被引用的文件？** 依次查清以下几处，结论附源码文件和行号：
   - iceberg-rust 0.11 有没有删除文件或清理孤儿文件的功能。已知 `expire_snapshots` 只改元数据；
   - rdl-compactor 依赖的 `nimtable/iceberg-compaction`（`versions.lock` 固定的 rev）和 `risingwavelabs/iceberg-rust` 分支有没有；
   - Lakekeeper v0.15.1 在过期快照或删表时，会不会自己删文件。
4. **都没有的话：** 给出 T53 自己实现的方案，说清只删除哪些文件（只被过期快照引用、当前快照不再引用的数据文件、manifest 和 manifest list），以及怎样防止误删正在写入的文件（例如只删超过 1 小时的对象）。本卡不实现。
5. **对照：** 在 J 栈上用 Spark 的 `expire_snapshots` 做同样的操作，确认它会删文件，记录删除的数量。用 J 栈镜像，表很小就行。

### ③ Iceberg Java 通过 Lakekeeper 写 RustFS

1. **Spark 4.1.4**：用 `versions.lock` 里的镜像，加上 Iceberg 1.12.0 的 Spark runtime 和 `iceberg-aws-bundle` 1.12.0。
   - 通过 REST catalog 连 Lakekeeper，凭据由 Lakekeeper 下发，不配置固定密钥；
   - 往 `ingest_probe.txn` 写 10,000 行，两个分区。
2. **Flink 2.3.1**：用 T36 构建的 Flink 镜像和依赖，做同样的事，`FlinkSink` 检查点间隔 10 秒，运行 2 分钟。
3. **核对：**
   - 用 `rdl sql` 读回，与写入的数据逐行一致；
   - 两边写出的分区 spec 和字段类型与 iceberg-rust 建的表一致，`event_time` 是 `timestamptz`；
   - **path-style 和临时凭据是否生效**（T44 在 Arroyo 上遇到过这两个问题）。
4. 把可用的配置片段（catalog 属性、S3 属性）放进 `bench/ingest/probe/`，T54 直接用。

### ④ Kafka Connect Iceberg sink

1. **构建：**
   - 用固定 digest 的 JDK 21 构建镜像，从 `apache/iceberg` 的 `apache-iceberg-1.12.0` 标签构建 Kafka Connect runtime 包（不带 Hive 的版本）；
   - Dockerfile 放在 `bench/ingest/probe/`，记录构建耗时和最终镜像大小。
2. **运行：** 在 `apache/kafka:4.3.2`（`versions.lock` 已有）上以分布式模式运行 Kafka Connect，连 `rdl-dev2` 上的 Redpanda v26.3.2。
   - Iceberg sink 用 Kafka 事务和控制主题保证提交，先确认 Redpanda 的事务功能已开启并能正常使用；
   - 输入为 JSON，用 `TimestampConverter` 把 `event_time` 转成时间戳；
   - `iceberg.control.commit.interval-ms = 10000`，REST catalog 连 Lakekeeper，凭据由 Lakekeeper 下发。
3. 以 1,000 条/秒写 5 分钟，停发后核对：
   - 行数一致，没有重复；
   - 分区正确，`event_time` 是 `timestamptz`；
   - 从停发到全部可见用了多久。
4. **故障：** 运行中杀掉 Connect worker 并重启一次，核对有没有重复或丢失。

### ⑤ 对象存储请求统计

1. **找办法：** 依次评估以下几种，选一种：
   - RustFS 1.0.7 自带的指标（OTLP 导出、Prometheus 端点）有没有按操作类型和桶区分的请求数和字节数；
   - RustFS 的审计日志或访问日志能否按请求统计；
   - 以上都不行时，在 RustFS 前面加一层只计数的反向代理。**这一层用 Rust 写，放在 `bench/ingest/probe/`，并评估它本身的 CPU 开销**；能用现成工具配置实现的，优先用现成工具。
2. **验证准确性：** 用已知的操作序列验证计数，例如 100 次 PUT、50 次 GET、1 次 LIST、10 次 DELETE，并记录字节数；计数必须准确。
3. **MinIO：** 用 MinIO 自带的 Prometheus 指标，做同样的验证。
4. **写进报告：** 两边的采集方法、指标名、准确性验证结果，以及采集本身的开销。

### ⑥ 写放大

1. 用 ① 的写入循环，改为每秒 1,000 行、**每 10 秒提交一次**，rdl-compactor 参数同 ①，跑 30 分钟。
2. 记录：
   - 写入的总字节数；
   - 合并重写的总字节数（从 rdl-compactor 日志的 `input_bytes` 累加）；
   - **写放大 = 合并重写字节数 ÷ 写入字节数**；
   - 30 分钟后当天分区的文件数和大小分布。
3. 按 INGEST.md 4.3 的预期，同一批数据会被反复重写。报告里说明重写了几轮，并估算 1 小时、1 天的写放大。

## 验收

| 项 | 标准 |
|---|---|
| ① | 1 小时跑完；提交耗时、冲突、合并结果都有数字；行数和 `txn_id` 核对通过；没被引用的文件有统计；当前快照是合并快照时位点恢复断言通过；有关掉合并的对照 |
| ② | Lakekeeper 是否接受过期有结论；文件清理有结论（附源码位置），没有现成实现时给出 T53 方案；有 Spark 对照 |
| ③ | Spark、Flink 各自写入并被 `rdl sql` 正确读回，或给出不能用的原始错误；配置片段已入库 |
| ④ | 构建可重复（固定镜像、固定标签）；写入核对通过；有故障重启的结果 |
| ⑤ | RustFS 和 MinIO 各有一种经过验证的请求计数方法 |
| ⑥ | 写放大有数字，并给出 1 小时、1 天的估算 |
| 测试 | `it_ingest_probe` 能在 `rdl-dev2` 上一条命令重跑（各步骤可用环境变量单独选择） |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` 通过 |
| 报告 | 6 个问题逐一给出结论；单列“T53/T54 要做的事”，包括 `rdl ingest` 的重试参数建议、rdl-compactor 是否要调重试、文件清理方案、请求计数方案、Kafka Connect 构建方法 |

报告要写明：耗时来自开发机，只用于判断可行性，不作为性能结论。

## 停止规则

- 任何一步出现**数据错误**：行丢失、重复，或合并后内容改变。停下汇报，起草上游 issue。
- ① 中追加提交在重试 10 次后仍然失败，并且 10 分钟内反复出现：停下汇报。这说明 F1 档在当前组件上不可行，需要开发者决定 INGEST 的档位。
- 需要升级 RustFS、Lakekeeper、iceberg-rust 或 Iceberg Java 才能继续：停下汇报，附版本和理由。
- ④ 无法从固定标签构建出可运行的 runtime 包：记录原始错误，跳过 ④ 的其余部分，继续其他步骤，不改用第三方构建的包。
- `rdl-dev2` 剩余磁盘低于 25 GB：停下汇报。Kafka Connect 构建和 Iceberg Java 依赖会占用较多空间，开工前先看 `df -h ~`。

## 资源与清理

- 所有 Docker 操作在 `rdl-dev2` 的 `flock /tmp/rdl-docker.lock` 内，锁内最后一步清理容器和数据卷（`rdl down --volumes --yes` 和本卡 compose 覆盖文件的 `down -v --remove-orphans`）。
- ① 占锁约 75 分钟，⑥ 约 35 分钟。报告写明每次占锁的时长。
- 编译设 `CARGO_PROFILE_DEV_DEBUG=0`。
- 原始结果归档到 `rdl-dev` 的 `/mnt/nas/rustdatalake/T52/`。归档前删除其中的临时凭据（T44 的结果文件出现过明文 STS 凭据）。

## 交付

- 一个 PR，分支 `task/T52-ingest-probe`。
- 报告 `docs/reports/T52.md`，同时放进 PR 描述。
- 上游 issue 草稿（如有）。
