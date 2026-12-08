# T27 迁移工具核心：发现、计划、复制、注册

- **里程碑：** M8（v1.1 迁移工具）
- **前置任务：** 无（T25、T26 已合并；J 栈 `bench/stacks/j/` 已可用）
- **范围：**
  - `crates/rdl-migrate/`（新增库 crate）；
  - `crates/rdl-cli/src/migrate.rs`（新增）、`crates/rdl-cli/src/main.rs` 中注册 `migrate` 子命令的部分、`crates/rdl-cli/Cargo.toml`；
  - `crates/rdl-init/src/lakekeeper.rs`、`crates/rdl-init/src/lib.rs`：只做一件事，让建桶和建 warehouse 的幂等逻辑可以接收桶名参数，并导出给 `rdl-migrate` 使用。`rdl init` 的现有行为不得改变；
  - 根目录 `Cargo.toml`（workspace 成员）、`Cargo.lock`；
  - `versions.lock` 的 `[crates]` 段：只新增 HMS 客户端 crate 一行；
  - `crates/rdl-cli/tests/it_migrate.rs`（新增）及其测试辅助代码；
  - `AGENTS.md` 中“仅在 `rdl-dev` 上手动运行的集成测试”列表：加一行 `it_migrate`；
  - `docs/upstream/`（如有新发现）、`docs/reports/T27.md`。
- **性质：** 新功能。不改动查询、写入、基准、compaction 的现有代码路径，不改动 `deploy/` 和 `bench/stacks/`。

## 背景

开工前先读 `docs/MIGRATION.md`，它是本卡的设计。本卡与设计冲突时以本卡为准，并在报告中指出。设计依据的源码调研见 `docs/research.md` 的 M1–M7。

开发者已确定：

- v1.1 只做**同名复制**：在 RustFS 上建与源同名的桶，按原 key 逐字节复制，然后注册原 metadata 路径。**不做路径重写，也不做原地注册。**
- 工具对源（HMS、源 S3）**只读**。

本卡实现 `rdl migrate plan` 和 `rdl migrate run`（含 `--dry-run`）。`validate`、`status`、`s3a` 支持和 README 由 T28 负责。

## 第 1 步：HMS 客户端选型

- 选用 `hive_metastore` crate（volo-thrift）。iceberg-catalog-hms 0.11 依赖它的 `^0.2.0`，crates.io 最新为 `0.4.0`。两者都试，选能连上 J 栈 HMS 3.1.3 的版本，优先选较新的。
- 编译检查要覆盖：
  - 开发者本机的 `x86_64-pc-windows-gnu`；
  - `rdl-dev` 上的 Linux；
  - 在报告中说明 macOS 和 Windows MSVC 的情况：可以用 `cargo check --target` 交叉检查；做不到就写“未验证”。
- 不使用 `iceberg-catalog-hms`，它不暴露原始表参数。
- 在 `versions.lock` 的 `[crates]` 段新增一行，注明版本和理由。

## 第 2 步：发现与计划（`rdl migrate plan`）

按 `docs/MIGRATION.md` 的“CLI”和“表的分类”两节实现，要求如下。

- **输入**：`--hms-uri thrift://...` 或 `--tables-file FILE`（每行 `db.table <metadata-location>`，`#` 开头为注释），二者必须且只能给一个。
- **源 S3**：
  - `--source-s3-endpoint` 必填；
  - 默认 path-style，`--source-virtual-host-style` 切换；
  - 凭据只从环境变量 `RDL_MIGRATE_SOURCE_ACCESS_KEY_ID`、`RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY`、`RDL_MIGRATE_SOURCE_SESSION_TOKEN`（可选）读取；
  - 计划文件、日志、错误信息中不得出现凭据。
- **分类**：HMS 中的每张表恰好得到一个状态：
  - `ready`、`already-migrated`、`resync`、`blocked`、`skipped-non-iceberg`、`skipped-view`、`filtered` 之一；
  - Iceberg 的判定：表参数 `table_type` 不区分大小写等于 `ICEBERG`；
  - `blocked` 只能用设计中列出的原因码。`alt-scheme` 在本卡一律 blocked；`bucket-rename-unsupported` 只在用户用 `--namespace-map` 之外的方式要求换桶时出现，本卡没有换桶参数，可以只保留枚举值。
- **可达文件集**：从 HMS 当前的 `metadata_location` 出发，枚举：
  - 所有保留快照（含 branch/tag 引用的快照）的 manifest list 和 manifest；
  - manifest 中状态为 ADDED/EXISTING 的数据文件和删除文件；
  - `statistics`、`partition-statistics` 文件；
  - 当前 metadata.json。

  metadata-log 中的历史 metadata 标记为“尽力复制”。用 iceberg-rust 0.11 的公开 API 实现，参考上游 `catalog/utils.rs` 的 `drop_table_data`。
- **预检**（在目标上只读）：
  - 目标 warehouse 的格式版本限制；
  - 名字冲突、UUID 冲突（按 `already-migrated` / `resync` / `diverged` 规则，见设计 D7）；
  - 属性黑名单（与 Lakekeeper v0.15.1 `validate_table_properties` 一致）；
  - 跨桶引用、源对象是否存在（HEAD）。
- **映射**：
  - 源桶 `B` → RustFS 桶 `B` → Lakekeeper warehouse：`B == lake` 时用现有的 `lake`，否则用名为 `B` 的新 warehouse；
  - HMS 库 `db` → namespace `db`，`--namespace-map db=ns` 可以改名；
  - `--include`、`--exclude` 用 `db.table` 通配。
- **输出**：
  - 默认写 `migrate-plan.json`（`--out` 可改），带 `format_version` 字段；
  - 终端打印摘要表：每类数量、对象数和字节数、要新建的桶、warehouse、namespace；
  - 末尾单独一节 “Not migrated (non-Iceberg)” 逐表列出 `db.table`、`table_type`、InputFormat 或 SerDe、location，并提示可以先在 Spark 用 `system.migrate` 或 `snapshot` 转换；
  - `--json` 时 stdout 只输出 JSON。
- **只读**：`plan` 对源和目标都不得做任何写操作，包括不建桶、不建 namespace。

## 第 3 步：执行（`rdl migrate run`）

- **执行前重新读取**：对每张表重新读 HMS（或 `--tables-file`），`metadata_location` 与计划不同的表标为 `stale` 并跳过。
- **建目标资源**：幂等地建桶、warehouse、namespace。warehouse 的存储配置与 `rdl init` 的 `lake` 相同，只换桶名，复用 `rdl-init` 的逻辑（见“范围”）。
- **复制**：
  - 用 `aws-sdk-s3`，GET 源对象、PUT 到 RustFS 的同一 key；超过 64 MiB 的对象用分片上传，16 MiB 一片；
  - 并发度用 `--concurrency` 设置，默认 8；
  - 顺序：数据文件和删除文件 → manifest → manifest list → 统计文件 → 历史 metadata（尽力）→ 当前 metadata.json；
  - 目标上已有同 key、同大小的对象就跳过；`--verify-checksums` 时还要比对两侧 SHA-256，不一致按错误处理，不覆盖。
- **注册**：
  - 一张表的对象全部复制成功后才注册；
  - 直接调用 `POST /catalog/v1/{warehouse-id}/namespaces/{ns}/register`，用 `reqwest`，不用 `RestCatalog::register_table`，原因见 `docs/research.md` M3；
  - `ready` 表用 `overwrite: false`；
  - `resync` 表用 `overwrite: true`。注册前必须再次确认目标当前的 `metadata-location` 在源 metadata 的 `metadata-log` 中，否则改为 `diverged`，不覆盖。
- **dry-run**：`--dry-run` 走完上面全部判断，打印将执行的动作和数量，不做任何写操作。
- **日志**：追加写 `<plan>.journal.jsonl`，内容包括复制的对象、注册结果、每张表的最终状态。续跑的正确性不依赖这个日志（见设计 D6）。
- **退出码**：`0` 全部完成；`2` 部分表 blocked、stale 或 diverged；`1` 出错。
- **测试钩子**：环境变量 `RDL_MIGRATE_FAIL_AFTER_OBJECTS=N` 在复制 N 个对象后以退出码 1 退出，只用于测试。在 `crates/rdl-migrate` 的模块文档中注明。

## 第 4 步：单元测试

不需要 Docker，至少覆盖以下内容：

- 表分类：Iceberg、非 Iceberg、视图、每个 `blocked` 原因码；
- 属性黑名单与 Lakekeeper v0.15.1 的规则一致，含 `write.metadata.metrics.*` 例外；
- `--tables-file` 解析；`--include`、`--exclude`、`--namespace-map`；
- `resync` 与 `diverged` 的判定（基于 metadata-log）；
- 复制顺序：当前 metadata.json 一定最后复制；
- 计划 JSON 不含任何凭据（构造带凭据的配置后，序列化计划并检查结果）。

## 第 5 步：集成测试 `it_migrate`（以 J 栈为源）

新增 `crates/rdl-cli/tests/it_migrate.rs`，标 `#[ignore]`，只在 `rdl-dev` 上 `/tmp/rdl-docker.lock` 锁内手动运行（耗时长，并依赖 J 栈镜像；CI 跳过）。测试内同时运行 J 栈和 R 栈，二者端口不冲突。锁内最后一步必须清理两套栈：`docker compose -f bench/stacks/j/compose.yaml --profile seed down -v --remove-orphans` 和 `rdl down --volumes --yes`。

**准备源（J 栈）：**

1. 用随机凭据生成 J 栈 `.env`，`docker compose -f bench/stacks/j/compose.yaml up -d --wait`。
2. 用 Spark 在 HMS 中建测试表。可以复用 `rdl_bench::spark` 的会话，或者 `docker compose exec spark spark-sql`。表放在 `s3://lake/hms-warehouse/` 下（`CREATE NAMESPACE hms.mig LOCATION 's3://lake/hms-warehouse/mig.db'`）。至少建以下这些表：
   - `mig.events`：不分区，3 次 `INSERT`，即 3 个快照；
   - `mig.orders_p`：按 `days(ts)` 分区，写 2 次，中间 `ALTER TABLE ... ADD COLUMN`（schema 演进）；再建一个 tag（`ALTER TABLE ... CREATE TAG t1`）；
   - `mig.orders_mor`：format v2，`write.delete.mode`/`write.update.mode` 设为 `merge-on-read`，执行一次 `DELETE` 和一次 `UPDATE`，产生 position delete 文件；
   - `mig.bad_props`：`TBLPROPERTIES ('write.data.path'='s3://lake/hms-warehouse/mig.db/bad_props/data')`，预期 `blocked: unsupported-property:write.data.path`；
   - 一张非 Iceberg 表 `mig.legacy_hive`：用 Thrift 直接在 HMS 中创建 `EXTERNAL_TABLE`（Parquet SerDe，location `s3a://lake/legacy/legacy_hive`），不需要数据。预期 `skipped-non-iceberg`。
3. 记下每张 Iceberg 表在 Spark 中的 `count(*)`，以及快照 id 列表（`SELECT snapshot_id FROM hms.mig.<t>.snapshots`）。

**目标（R 栈）：** `rdl up`（不带 seed 和流）。

**断言：**

| # | 步骤 | 通过条件 |
| --- | --- | --- |
| 1 | `rdl migrate plan --hms-uri thrift://127.0.0.1:29083 --source-s3-endpoint http://127.0.0.1:29000 --include 'mig.*' --json` | `events`、`orders_p`、`orders_mor` 为 `ready`；`bad_props` 为 `blocked` 且原因码正确；`legacy_hive` 为 `skipped-non-iceberg`；计划文件中搜不到源凭据字符串 |
| 2 | 计划前后对比 RustFS `lake` 桶的对象清单和 Lakekeeper 的表清单 | 完全不变（`plan` 只读） |
| 3 | `rdl migrate run plan.json --dry-run` | 输出列出将复制的对象数；RustFS 对象清单和 Lakekeeper 表清单不变 |
| 4 | `RDL_MIGRATE_FAIL_AFTER_OBJECTS=5 rdl migrate run plan.json --concurrency 1`（并发为 1，保证恰好复制 5 个对象） | 退出码 1；Lakekeeper 中没有任何 `mig.*` 表 |
| 5 | `rdl migrate run plan.json` | 退出码 2（因为 `bad_props` blocked）；本次实际复制的对象数 = 总对象数 − 第 4 步已复制的对象数 |
| 6 | 用 Lakekeeper `loadTable` 读每张迁移表 | table UUID、`current-snapshot-id`、快照 id 集合、`metadata-location` 与源一致；`orders_p` 的 tag `t1` 存在 |
| 7 | `rdl sql -e "SELECT count(*) FROM mig.<t>"`（`RDL_NAMESPACE` 按需设置） | 三张表都等于 Spark 中记下的行数（`orders_mor` 已应用删除） |
| 8 | 再跑一次 `rdl migrate run plan.json` | 复制 0 个对象；三张表为 `already-migrated`；退出码 2（仅 `bad_props`） |
| 9 | 在 J 栈向 `mig.events` 再 `INSERT` 一次，然后用旧计划 `run` | `events` 报告 `stale`，目标不变 |
| 10 | 重新 `plan` 后 `run` | `events` 为 `resync`；只复制新增对象；目标 `current-snapshot-id` 等于源的最新快照；`count(*)` 一致 |
| 11 | 通过 `rdl sql` 向目标 `mig.orders_p` `INSERT` 一行，再在 J 栈向源 `mig.orders_p` `INSERT` 一行，然后重新 `plan` | `orders_p` 为 `blocked: diverged`；`run` 不覆盖目标（目标的 `metadata-location` 不变） |

在报告中写明各步耗时、复制的对象数和字节数、总占锁时长。

## 验收

| 验收项 | 命令或方法 | 通过条件 |
| --- | --- | --- |
| HMS 客户端选型 | 第 1 步 | 报告写明选用版本、理由、各平台编译结果 |
| 单元测试 | `cargo test -p rdl-migrate -p rdl-cli -p rdl-init` | 通过 |
| 集成测试 | 在 `rdl-dev` 上，锁内运行 `CARGO_PROFILE_DEV_DEBUG=0 cargo test -p rdl-cli --test it_migrate -- --ignored --nocapture` | 第 5 步 11 项断言全部通过；报告附输出摘要和占锁时长 |
| `rdl init` 不受影响 | `cargo test -p rdl-init`，以及在 `rdl-dev` 上跑 `it_init` | 通过 |
| 帮助信息 | `rdl migrate --help`、`rdl migrate plan --help` | 选项与 `docs/MIGRATION.md` 的 CLI 一节一致（`validate`、`status`、`--allow-alternative-schemes` 除外，由 T28 实现） |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 改动范围 | `git diff --stat main` | 只改动本卡“范围”中列出的文件 |

## 停止规则

- `hive_metastore` 的各个版本都连不上 HMS 3.1.3，或者在发布平台（Linux x86_64/arm64、Windows MSVC、macOS）中任一平台上编译失败：停止汇报，写明 crate、版本和错误。不要改用直连 HMS 数据库，也不要把 HMS 发现做成可选 feature 来绕过，由开发者决定。
- Lakekeeper register 的实际行为与 `docs/research.md` M1 不符（例如 `overwrite` 不生效，或拒绝了设计认为合法的表）：停止汇报，附请求、响应和 Lakekeeper 日志。
- iceberg-rust 读 Spark 写的表时行数与 Spark 不一致（例如 `orders_mor` 的 position delete 没有被应用）：这是第 7 步的失败。停止，起草上游 issue，不要改测试数据绕开，也不要删掉这张表。
- 需要改写元数据、改写路径，或需要对源 HMS 或源 S3 做任何写操作才能完成某一步：停止。
- 不许为通过测试在复制或注册上加重试来掩盖失败。分片上传失败时按 S3 语义 abort 后报错。
- `rdl-dev` 剩余空间不足 25 GB：停止汇报。

## 交付

- PR：分支 `task/T27-migrate-core`。
- 报告：`docs/reports/T27.md`，按 `docs/tasks/_REPORT_TEMPLATE.md` 编写。包括：HMS 客户端选型与编译结果、新增依赖及理由、集成测试 11 项结果、复制统计、占锁时长、新增的上游 issue 草稿。
