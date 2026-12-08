# T28 迁移校验、状态与切换文档

- **里程碑：** M8（v1.1 迁移工具）
- **前置任务：** T27（`crates/rdl-migrate` 与 `rdl migrate plan/run` 已合并）
- **范围：**
  - `crates/rdl-migrate/`：新增校验模块、状态模块、`s3a`/`s3n` 支持；
  - `crates/rdl-cli/src/migrate.rs`：`validate`、`status` 子命令与 `--allow-alternative-schemes`；
  - `crates/rdl-cli/Cargo.toml`（如需新增依赖）、`Cargo.lock`；
  - `crates/rdl-cli/tests/it_migrate_validate.rs`（新增）；
  - `AGENTS.md` 中“仅在 `rdl-dev` 上手动运行的集成测试”列表：加一行 `it_migrate_validate`；
  - `README.md`、`README_ZH.md`：新增“Migrating from Hive Metastore + Spark”一节（中英一致）；
  - `CHANGELOG.md`：新增 `[Unreleased]` 一节并记一条；
  - `docs/upstream/`（如有新发现）、`docs/reports/T28.md`。
- **性质：** 在 T27 的基础上新增功能和文档。不改动 T27 的复制、注册语义（发现缺陷时修，并在报告中写明），不改动查询、写入、基准代码和 `deploy/`、`bench/`。

## 背景

开工前先读 `docs/MIGRATION.md`（特别是“校验”“切换流程”两节）和 `docs/reports/T27.md`。

## 第 1 步：`rdl migrate validate`

按 `docs/MIGRATION.md` 的“校验”一节实现三个级别：`metadata`、`count`、`sample`（默认）。

- **源侧**：
  - 用 `StaticTable::from_metadata_file` 打开计划中记录的源 metadata（不经过 HMS），FileIO 指向源 S3，凭据从 T27 定义的环境变量读取；
  - FileIO 的构造要集中在一个按 scheme 分派的函数里。T32 会在这里加入 HDFS 存储（`iceberg::io::Storage` 的实现），本卡只有 S3；
  - 注册到一个独立的 DataFusion 会话。可以用 `iceberg-datafusion` 的静态表 provider；没有合适的 provider 时，用 iceberg-rust scan 直接计数。在报告中写明用的是哪种。
- **目标侧**：用 `rdl sql` 现有的 Lakekeeper catalog。
- **`metadata` 级别**：按 `docs/MIGRATION.md`“校验”一节的表格实现，**按计划中的映射比较**。
  - 与映射无关的项：table UUID、`current-snapshot-id`、快照 id 集合、每个快照的序列号和父快照、refs、当前 schema id、默认分区规格 id、默认排序 id、快照摘要中的计数。这些项要求两侧完全相等。
  - 与路径有关的项：`metadata-location`、表 `location`、当前快照可达的数据文件和删除文件集合。要求目标值等于“源值经映射”；文件集合要一一对应、数量相等、记录数相等，数据文件和 equality delete 文件的大小也要相等。
  - 映射恒等（T27 的所有表）时，上面的规则退化为逐字节相等。
  - 本卡没有非恒等映射的真实数据。单元测试要手工构造一对“源 metadata、经映射的目标 metadata”，覆盖以下情况：映射正确时通过；漏改一个路径时失败；多出或缺少一个文件时失败。T31 的 e2e 会用真实的改写结果再验证一次。
- **`count` 级别**：对当前快照和最近 `--snapshots N` 个快照（默认 3），两侧分别计 `count(*)`，结果包含删除文件的效果。
- **`sample` 级别**：
  - 按 schema 自动生成指纹查询：对每个基本类型列算 `count(col)`、`min`、`max`，对数值列算 `sum`；嵌套类型列跳过并在结果中注明；
  - `--queries FILE.sql` 可以重复给出，每个文件一条查询，两侧各跑一次；
  - 结果用 `rdl_bench::compare`（T08 的比对器，浮点容差 1e-6）比较。不许为了让结果一致而改写用户查询。
- **输出**：
  - 写 `<plan>.validation.json`；
  - 终端打印每张表、每个级别的通过或失败，失败项给出两侧的值；
  - 任一不一致时退出码 1；计划中只有 blocked 或 skipped 的表不算失败。

## 第 2 步：`rdl migrate status`

只读，不写任何东西。对计划中的每张表显示：

- 计划状态；
- 日志中记录的执行结果；
- 目标当前状态（是否已注册、`metadata-location` 是否与计划一致）；
- 源当前状态（HMS 的 `metadata_location` 是否已前进）；
- 最近一次校验结果（如有）。

`--json` 时 stdout 只输出 JSON。

## 第 3 步：`--allow-alternative-schemes`

- `plan` 和 `run` 新增 `--allow-alternative-schemes`。
- 加上它时，路径为 `s3a://`、`s3n://` 的表不再标为 `blocked: alt-scheme`，计划中增加一个动作：在目标 warehouse 的存储配置上设 `allow-alternative-protocols: true`（Lakekeeper 的 warehouse 存储配置更新接口）。
- `run` 时幂等地执行这个动作。
- 对 `lake` warehouse 执行后，`rdl init` 再次运行仍须成功：它的一致性校验不应把这个字段当作不一致。在集成测试里验证。

## 第 4 步：集成测试 `it_migrate_validate`

新增 `crates/rdl-cli/tests/it_migrate_validate.rs`，标 `#[ignore]`，只在 `rdl-dev` 上 `/tmp/rdl-docker.lock` 锁内运行（CI 跳过）。锁内最后一步清理 J 栈和 R 栈，方法同 T27。

**准备：**

1. 拉起 J 栈，按 `bench/stacks/README.md` 2.2 节的流程把 **TPC-H SF0.1**（`rdl seed tpch-sf0.1`）写入 J 栈并注册进 HMS。可以复用 `rdl-bench` 中已有的 J 栈灌数代码，必要时把它改为 `pub`，并在报告中说明。
2. 用 Spark 建一张 `s3a://` 表 `mig.s3a_events`：`LOCATION 's3a://lake/hms-warehouse/mig.db/s3a_events'`，写入 2 次。
3. 用 Spark 建一张 `merge-on-read` 表 `mig.orders_mor`（同 T27），执行一次 `DELETE`。
4. 拉起 R 栈（`rdl up`，不带 seed），然后 `rdl migrate plan` 和 `rdl migrate run`，带 `--allow-alternative-schemes`。

**断言：**

| # | 步骤 | 通过条件 |
| --- | --- | --- |
| 1 | `plan` 不带 `--allow-alternative-schemes` | `s3a_events` 为 `blocked: alt-scheme` |
| 2 | 带上该参数后 `plan` 和 `run` | `s3a_events` 迁移成功，`rdl sql` 能查到，行数等于 Spark |
| 3 | 之后再运行 `rdl init` | 成功，没有报 warehouse 配置不一致 |
| 4 | `rdl migrate validate plan.json --queries bench/queries/tpch/q01.sql ... --queries bench/queries/tpch/q22.sql` | 全部表的三个级别都通过；22 条 TPC-H 查询两侧结果一致 |
| 5 | 交叉核对：每张迁移表在 J 栈 Spark 中的 `count(*)` | 与目标 `rdl sql` 的 `count(*)` 相等（覆盖 Spark 与 iceberg-rust 对删除文件处理的差异） |
| 6 | 故障注入 A：在 RustFS 上把某张 TPC-H 表的一个数据文件换成同名、内容不同的合法 Parquet（行数不同） | `validate` 退出码 1，`count` 或 `sample` 级别报告该表不一致 |
| 7 | 故障注入 B：删除 RustFS 上另一张表的一个 manifest | `validate` 退出码 1，报告读取失败而不是崩溃 |
| 8 | `rdl migrate status plan.json --json` | 每张表的状态与上面的操作相符；运行前后 RustFS 和 Lakekeeper 都没有被写入 |

故障注入直接用 `aws-sdk-s3` 操作 RustFS，不要通过 `rdl migrate` 本身。

在报告中写明各步耗时、校验耗时（按级别）和总占锁时长。

## 第 5 步：文档

- **README**：在 `README.md` 和 `README_ZH.md` 中新增迁移一节，内容包括：
  - 适用范围（HMS + S3 兼容存储上的 Iceberg 表）；
  - 不迁移的内容（非 Iceberg 表、视图，并链接 `docs/MIGRATION.md`）。路径改写（换桶名、前缀）和 HDFS 源由 T31、T32 补充到这一节，本卡写一句“coming in a later release”即可；
  - 切换流程 7 步（照抄设计，命令给出 bash 和 PowerShell 两种写法）；
  - 源凭据环境变量；
  - 退出码。
- **CHANGELOG**：在 `CHANGELOG.md` 的 `[1.0.0]` 之上新增 `## [Unreleased]` 一节（目前没有），在其中加一条 “Added: `rdl migrate` (T27, T28)”。

## 验收

| 验收项 | 命令或方法 | 通过条件 |
| --- | --- | --- |
| 单元测试 | `cargo test -p rdl-migrate -p rdl-cli` | 通过；至少覆盖指纹查询生成（各类型列）、结果比较、`metadata` 级别的映射比较（见第 1 步）、`--allow-alternative-schemes` 的计划动作 |
| 集成测试 | 在 `rdl-dev` 上，锁内运行 `CARGO_PROFILE_DEV_DEBUG=0 cargo test -p rdl-cli --test it_migrate_validate -- --ignored --nocapture` | 第 4 步 8 项断言全部通过 |
| T27 回归 | 同一锁内或另一次锁内运行 `it_migrate` | 通过 |
| 文档一致 | 逐节对照 `README.md` 与 `README_ZH.md` 的迁移一节 | 命令和内容一致，仓库内链接有效 |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 改动范围 | `git diff --stat main` | 只改动本卡“范围”中列出的文件 |

## 停止规则

- 断言 4 或 5 失败，且原因是 iceberg-rust、DataFusion 的读取结果与 Spark 不同（不是复制或注册的问题）：停止，起草上游 issue。不改查询、不改容差、不把该表或该查询移出测试。
- 断言 6 或 7 没有被 `validate` 发现：这是校验设计不足。停止汇报，不要专门为这两种注入方式写特判代码。
- Lakekeeper 的 warehouse 存储配置更新接口不能只改 `allow-alternative-protocols`（例如要求重传凭据，或会改动其他字段）：停止汇报，附请求和响应。
- 需要改写元数据或写源端才能完成：停止。

## 交付

- PR：分支 `task/T28-migrate-validate`。
- 报告：`docs/reports/T28.md`，按 `docs/tasks/_REPORT_TEMPLATE.md` 编写。包括：源侧读取方式、8 项断言结果、校验耗时、占锁时长、新增的上游 issue 草稿。
