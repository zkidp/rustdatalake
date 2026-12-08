# T31 迁移工具：路径改写（S3 换桶名和前缀，为 HDFS 源打基础）

- **里程碑：** M8（v1.1 迁移工具）
- **前置任务：** T27、T28（`rdl migrate plan/run/validate` 已合并；`validate` 已按映射比较）
- **范围：**
  - `crates/rdl-migrate/`：新增 `rewrite` 模块、`--map-prefix` 映射、改写对象的续跑标记、增量改写；
  - `crates/rdl-cli/src/migrate.rs`：`--map-prefix` 参数；
  - `crates/rdl-migrate/Cargo.toml`、`Cargo.lock`：如需直接依赖 `parquet`、`arrow`、`apache-avro`，版本必须与 `iceberg 0.11` 已用的版本相同，不新增第二个版本；
  - `crates/rdl-cli/tests/it_migrate_rewrite.rs`（新增）；
  - `AGENTS.md` 中“仅在 `rdl-dev` 上手动运行的集成测试”列表：加一行 `it_migrate_rewrite`；
  - `README.md`、`README_ZH.md` 迁移一节：补充“换桶名和前缀”的用法；`CHANGELOG.md` 的 `[Unreleased]` 加一条；
  - `docs/MIGRATION.md`：只允许修改 D8 的“与 Java 的不同之处”，写入第 4 步的核实结果；
  - `docs/upstream/`（如有新发现）、`docs/reports/T31.md`。
- **性质：** 在 T27、T28 的基础上新增功能。恒等映射（不给 `--map-prefix`）时的行为必须与 T27 完全相同。

## 背景

开工前先读：

- `docs/MIGRATION.md`，特别是 D1、D6、D8 和“表的分类”；
- `docs/research.md` 的 M8（Iceberg Java `RewriteTablePath`）和 M9（iceberg-rust 0.11 的写入 API）；
- `docs/reports/T27.md`、`docs/reports/T28.md`。

开发者 2026-12-08 确定：v1.1 支持路径改写。它对 HDFS 源是必需的，对 S3 源可选（换桶名或前缀）。本卡只做改写本身，用 S3 源（J 栈）验证；HDFS 源由 T32 接入，复用本卡的改写器。

## 第 1 步：映射与计划

- `plan` 新增 `--map-prefix SRC=DST`，可重复给出。规则见设计 D8：
  - 按最长前缀匹配，按 `/` 分段；
  - DST 必须是 `s3://` 前缀；
  - SRC 可以是 `s3://`、`s3a://`、`s3n://` 或 `hdfs://`。本卡只能验证 S3 系 SRC；`hdfs://` 的 SRC 只做解析和单元测试。
- 映射写进计划 JSON 的 `mappings` 字段（T27 已预留）。
- 计划阶段对每张 Iceberg 表：
  - 恒等映射可用（没有映射规则命中，且路径落在目标上不需要改变）：`action: copy`，与 T27 相同；
  - 有映射规则命中：`action: rewrite`。检查可达路径是否全部落在某个 SRC 之下（否则 `blocked: unmapped-path`），映射后的路径是否落在同一个目标桶里（否则 `multi-bucket`）；
  - 需要改写但遇到不支持的情形：`blocked: rewrite-unsupported:<what>`，取值只能是 `format-v3`、`format-v1`（只在第 4 步实测确认之后才启用）、`pos-delete-row-data`；
  - 计划里记录映射后的 metadata 位置，以及要改写的文件数和要原样复制的文件数。
- 计划阶段检查 position delete 文件是否带 `row` 列数据，需要读这些文件的 Parquet footer 和 `row` 列。计划摘要中写明读了多少字节。
- `rewrite-required` 的含义改为：路径需要改变，但用户没有给出映射。

## 第 2 步：改写器

按设计 D8 的表格实现，要点：

- **metadata.json**：
  - 在 `serde_json::Value` 上改写设计列出的字段，其余字段（包括未知字段）原样保留；
  - 写完后用 `iceberg::spec::TableMetadata` 解析一遍，确认合法；
  - 历史 metadata（metadata-log 中的各项）同样改写，按“尽力”处理。
- **manifest**：
  - 用 `ManifestWriterBuilder` 和公开的 `add_file` / `add_existing_file` / `add_delete_file` 写出；
  - 每个条目的状态、快照 id、数据序列号、文件序列号与源相同；
  - `DataFile` 用 `DataFileBuilder` 从源条目逐字段复制，只改 `file_path`。position delete 条目另外改 `file_size_in_bytes`、字段 2147483546 的上下界（与 Java `replacePathBounds` 相同：上下界相等时映射，否则置空）和 `referenced_data_file`（有值且在 SRC 之下就映射）。
  - 不许绕开公开 API 自己拼 Avro。公开 API 表达不了某种条目时，按停止规则处理。
- **manifest list**：
  - 用 `ManifestListWriter`，按源的格式版本、快照 id、父快照 id、序列号构造；
  - 逐项复制源 `ManifestFile`，只改 `manifest_path` 和 `manifest_length`；
  - `manifest_length` 取目标上该 manifest 的实际长度：本次改写的，取写出的长度；以前已改写的，HEAD 目标对象取长度。不许沿用源长度（设计 D8 第 3 点）。
- **position delete 文件**：
  - 用 `parquet` / `arrow` 逐批读取，把 `file_path` 列映射后写出；
  - 保留行顺序、Parquet schema 中的字段 id 和压缩方式；
  - `row` 列有任何非空值时，该表失败（计划阶段本应已经标为 blocked）。
- **统计文件、分区统计文件、数据文件、equality delete 文件**：原样复制到映射后的 key，复制后核对大小。
- **对象标记**：改写生成的对象带 `x-amz-meta-rdl-migrate-source` 和 `x-amz-meta-rdl-migrate-table-uuid`，按设计 D6 判断续跑或冲突。
- **执行顺序**：按设计“CLI”一节的 9 步执行。position delete 和 manifest 改写完成并记录新大小以后，才写引用它们的上一层文件。
- **读回检查**：按设计 D8 的“正确性检查”实现，不能关闭，没有跳过它的参数。

## 第 3 步：增量改写（resync）

- 源前进后重新 `plan`：
  - 目标上已有、带本表标记的改写对象，不再改写；
  - 只改写新出现的 metadata.json、manifest list，以及新 manifest 和新 position delete 文件；
  - 新 manifest list 中引用的旧 manifest，其 `manifest_length` 取目标实际长度。
- `resync` 的判定按设计 D7：目标的 `metadata-location` 必须是源 `metadata-log` 中某一项映射后的位置。

## 第 4 步：核实两处与 Java 的差异（调查，不是通过条件）

在 J 栈的 Spark（Iceberg 1.12.0）上：

1. 对 MoR 表 `mig.orders_mor`，读出源 delete manifest 中 position delete 条目的 `referenced_data_file`，看 Spark 是否写了这个字段。
2. 对同一张表执行 `CALL hms.system.rewrite_table_path(table => 'mig.orders_mor', source_prefix => 's3://lake/hms-warehouse', target_prefix => 's3://lake/java-rewrite')`，再读 staging 中改写后的 delete manifest，看 `referenced_data_file` 是否仍指向旧前缀。
3. 用 `start_version` 跑一次增量 `rewrite_table_path`，检查新 manifest list 中旧 manifest 的 `manifest_length` 是否等于源长度，再与该 manifest 改写后的实际长度比较。

结果写进报告，并更新 `docs/MIGRATION.md` D8 的第 2、3 点（写“已核实”或“不成立”）。确认是 Iceberg Java 的问题时，按 `AGENTS.md` 起草 `docs/upstream/iceberg-<短名>.md`。

v1 表的 EXISTING 条目（设计 D8 第 6 点）同样要在这一步实测：建一张 `'format-version'='1'` 的表，执行一次会产生 EXISTING 条目的操作（例如 `CALL ... rewrite_manifests` 或部分覆盖写），然后用改写器改写。写不出与源等价的 manifest 时，启用 `rewrite-unsupported:format-v1`，并起草 iceberg-rust 上游 issue。

## 第 5 步：单元测试

不需要 Docker，至少覆盖：

- 映射：最长前缀、分段匹配（`s3://a/b` 不匹配 `s3://a/bc`）、不在任何 SRC 下、多个目标桶、`hdfs://ns1/...` 的解析；
- metadata.json 改写：设计列出的每个字段都被改写；构造一个带未知字段的 JSON，改写后未知字段原样保留；快照、序列号、schema、规格、refs 不变；
- manifest 改写：ADDED/EXISTING/DELETED 三种状态各一条，改写后读回，状态、快照 id、两个序列号、分区值、指标都与源相同；
- position delete：上下界相等和不相等两种情况；`referenced_data_file` 有值和无值；带 `row` 列数据时失败；
- manifest list：改写后的序列号、`min_sequence_number`、`added_snapshot_id` 与源相同，`manifest_length` 等于实际长度；
- 续跑标记：目标已有带本表标记的对象时跳过，标记不符时得到 `target-object-conflict`。

## 第 6 步：集成测试 `it_migrate_rewrite`（J 栈，S3 换桶名和前缀）

新增 `crates/rdl-cli/tests/it_migrate_rewrite.rs`，标 `#[ignore]`，只在 `rdl-dev` 上 `/tmp/rdl-docker.lock` 锁内运行（CI 跳过）。锁内最后一步清理 J 栈和 R 栈，方法同 T27。

**准备源（J 栈 Spark）：** 表都放在 `s3://lake/hms-warehouse/mig.db/` 下。

- `mig.events`：不分区，3 个快照；
- `mig.orders_p`：按 `days(ts)` 分区，写 2 次，中间做一次 schema 演进，再建 tag `t1`；
- `mig.orders_mor`：v2，merge-on-read，执行一次 `DELETE` 和一次 `UPDATE`；
- `mig.stats`：写 2 次后执行 `CALL hms.system.compute_table_stats('mig.stats')`，产生 Puffin 统计文件；
- `mig.v1_table`：`'format-version'='1'`，产生 EXISTING 条目（见第 4 步）；
- `mig.v3_table`：`'format-version'='3'`，写 1 次；
- `mig.outside`：`LOCATION 's3://lake/elsewhere/outside'`，写 1 次。给了映射但没有覆盖它，所以预期为 `unmapped-path`；用户可以再加一条恒等映射 `s3://lake/elsewhere=s3://lake/elsewhere` 来迁移它，本测试不做。

记下每张表在 Spark 中的 `count(*)` 和快照 id 列表。

**目标（R 栈）：** `rdl up`（不带 seed 和流）。

映射：`--map-prefix s3://lake/hms-warehouse=s3://lake2/migrated`。目标桶 `lake2` 和 warehouse `lake2` 由 `run` 新建。

**断言：**

| # | 步骤 | 通过条件 |
| --- | --- | --- |
| 1 | 不带 `--map-prefix` 运行 `plan` | 所有表都是 `ready`、`action: copy`（恒等映射，与 T27 相同），没有 `rewrite-required` |
| 2 | 带映射运行 `plan` | `events`、`orders_p`、`orders_mor`、`stats` 为 `ready`、`action: rewrite`；`v3_table` 为 `blocked: rewrite-unsupported:format-v3`；`outside` 为 `blocked: unmapped-path`；`v1_table` 是 `ready` 还是 `blocked: rewrite-unsupported:format-v1`，取决于第 4 步的结论；RustFS 和 Lakekeeper 都没有被写入 |
| 3 | `RDL_MIGRATE_FAIL_AFTER_OBJECTS=N run --concurrency 1`。N 取一个能让中断落在 manifest 改写阶段的值，在测试中由计划算出 | 退出码 1；Lakekeeper 中没有 `mig.*` 表 |
| 4 | 再次 `run` | 退出码 2（只有 blocked 表）；没有任何 `target-object-conflict`（第 3 步写下的改写对象被识别为本工具的）；日志记录的“本次改写对象数”小于“总改写对象数” |
| 5 | 对每张迁移表用 Lakekeeper `loadTable` | `metadata-location` 和 `location` 以 `s3://lake2/migrated/` 开头，且等于源值经映射；UUID、快照 id 集合、每个快照的序列号、schema id、规格 id、refs（含 `t1`）与源相同；`stats` 的统计文件路径已映射、大小不变 |
| 6 | `rdl migrate validate plan.json --level sample` | 全部通过（T28 的映射比较） |
| 7 | `rdl sql` 对每张表 `count(*)` | 等于 Spark 中记下的行数（`orders_mor` 已应用删除） |
| 8 | Java 读取者核对：`docker run --rm --network host` 运行 J 栈的 Spark 镜像，以路径方式加载每张表映射后的 metadata.json（`spark.read.format("iceberg").load("s3://lake2/migrated/.../vN.metadata.json")`，`s3.endpoint` 指向 `http://127.0.0.1:9000`，凭据用 R 栈 `.env` 中的 RustFS 凭据） | 每张表的 `count(*)` 与第 7 步相同。这一项证明改写后的 Avro 和 Parquet 能被 Iceberg Java 正确读取 |
| 9 | 在源 `mig.orders_mor` 上再执行一次 `DELETE`，用旧计划 `run` | `orders_mor` 为 `stale`，目标不变 |
| 10 | 重新 `plan` 后 `run` | `orders_mor` 为 `resync`；只改写新的 metadata 文件；之后第 5–8 项对这张表重新检查并通过 |
| 11 | 全程对源做只读检查：测试开始和结束时，各列一次源 `lake` 桶的对象清单（key、大小、ETag） | 两次完全相同 |

恒等映射的回归由 T27 的 `it_migrate` 覆盖，见“验收”。

在报告中写明：各步耗时、改写的文件数和字节数、读回检查的耗时占比、总占锁时长。

## 验收

| 验收项 | 命令或方法 | 通过条件 |
| --- | --- | --- |
| 单元测试 | `cargo test -p rdl-migrate -p rdl-cli` | 通过，覆盖第 5 步全部内容 |
| 集成测试 | 在 `rdl-dev` 上，锁内运行 `CARGO_PROFILE_DEV_DEBUG=0 cargo test -p rdl-cli --test it_migrate_rewrite -- --ignored --nocapture` | 第 6 步 11 项断言全部通过 |
| T27、T28 回归 | 锁内运行 `it_migrate`、`it_migrate_validate` | 通过 |
| 第 4 步调查 | 报告和 `docs/MIGRATION.md` D8 | 3 项调查和 v1 实测都有明确结论；确认的上游问题都有草稿 |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 改动范围 | `git diff --stat main` | 只改动本卡“范围”中列出的文件 |

## 停止规则

- iceberg-rust 0.11 的公开写入 API 表达不了某种源条目，导致读回检查不通过：
  - v1 的 EXISTING 条目，按第 4 步处理，启用 `rewrite-unsupported:format-v1`；
  - 其他情况一律停止汇报，起草 iceberg-rust 上游 issue。
  - 不要自己拼 Avro，不要 fork iceberg-rust，也不要放宽读回检查。
- 断言 8（Java 读取）失败：说明我们写出的文件与 Java 不兼容。停止汇报，附失败的文件和 Spark 报错，不要把这项改成可选。
- 断言 6 或 7 失败，原因在改写（不是 iceberg-rust 读取 Spark 文件的已知问题）：停止汇报。
- 需要覆盖目标上已有对象、或写源端，才能完成某一步：停止。
- 不许为了通过测试在改写或复制上加重试来掩盖失败。
- `rdl-dev` 剩余空间不足 25 GB：停止汇报。

## 交付

- PR：分支 `task/T31-migrate-rewrite`。
- 报告：`docs/reports/T31.md`，按 `docs/tasks/_REPORT_TEMPLATE.md` 编写。包括：第 4 步的调查结论、新增依赖及理由、11 项断言结果、改写统计、占锁时长、新增的上游 issue 草稿。
