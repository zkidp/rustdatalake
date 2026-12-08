# v1.1 迁移工具设计：从 J 栈迁到 rustdatalake

本文是 v1.1 迁移工具 `rdl migrate` 的设计，配套任务卡为 `docs/tasks/T27-migrate-core.md` 和 `docs/tasks/T28-migrate-validate.md`。与 `docs/DESIGN.md` 冲突时以本文和任务卡为准。源码层面的调研证据见 `docs/research.md` 的“v1.1 迁移工具调研”一节（M1–M7）。

## 背景与目标

基准（`results/README.md`）显示，J 栈（MinIO + Hive Metastore + Spark）的资源占用是 R 栈的 3–5 倍，SF10 在默认配置下 OOM。v1.1 的下一个功能是把用户从 J 风格的栈迁到 rustdatalake。控制面已降级：Lakekeeper 和 RustFS 都自带 UI。

迁移源与目标：

| | 源（J 风格） | 目标（rustdatalake） |
| --- | --- | --- |
| Catalog | Hive Metastore（Thrift，测试用 HMS 3.1.3） | Lakekeeper REST catalog（v0.15.1） |
| 对象存储 | MinIO 或任意 S3 兼容存储 | RustFS |
| 引擎 | Spark + Iceberg | DataFusion（`rdl sql`）、RisingWave、compactor |

**目标**

1. 自动发现 HMS 里的 Iceberg 表，注册进 Lakekeeper，保留快照历史（快照 id、schema、分区规格、branch/tag 全部不变），不重写数据。
2. 把数据文件和元数据文件从源存储复制到 RustFS。
3. 校验：行数、快照 id，以及抽样查询结果在源和目标之间一致。
4. 提供只读的计划（plan）、dry-run，执行可重复、可从中断处续跑。
5. 非 Iceberg 的 Hive 表不迁移，但要逐表列出并说明原因。

**非目标（v1.1）**

- 路径重写：目标桶名或前缀与源不同的情况，留到 v1.2，见决策 D1。
- 原地注册（不复制、让 Lakekeeper 直接指向旧 MinIO），见决策 D1。
- 迁移非 Iceberg 的 Hive 表（Parquet/ORC/文本表）、Hive 视图、Iceberg 视图。
- HMS 中的权限、owner、表统计信息、Hive 列统计。Iceberg 表自身的注释和属性存放在 metadata.json 里，会原样保留。
- 持续双向同步。工具只支持“源冻结后的最后一次增量同步”，不支持两边同时写入。
- 对源做任何写操作。工具对 HMS 和源存储**只读**，不删除、不标记、不修改源上的任何东西。
- 加密表（Iceberg table encryption）：计划阶段标为 blocked。

## 关键事实（决定方案的约束）

以下每条都已在源码中核实，出处见 `docs/research.md` 的 M1–M7。

1. **Iceberg 元数据里的路径只含 scheme、桶和 key，不含 endpoint。** metadata.json、manifest list、manifest、position delete 文件里记的是 `s3://lake/hms-warehouse/mig.db/events/data/xxx.parquet` 这样的绝对路径，S3 endpoint 是 FileIO 的配置，不写进元数据。所以只要把对象**按相同的桶名和 key** 复制到 RustFS，所有元数据文件可以逐字节原样使用，不需要改写任何路径。
2. **Lakekeeper 的 register 接口**（`POST /catalog/v1/{warehouse-id}/namespaces/{ns}/register`，请求体 `{name, metadata-location, overwrite}`）在 v0.15.1 中会：
   - 要求 metadata 文件位置和表 location 都在 warehouse 存储配置的基础位置之下（`require_allowed_location`）；
   - **用 warehouse 自己的存储配置读取 metadata 文件**，也就是从 Lakekeeper 容器内访问 RustFS。所以必须先复制，再注册；
   - 拒绝属性中含 `write.data.path`、`write.object-storage.path`、`write.folder-storage.path`，或除 `write.metadata.previous-versions-max`、`write.metadata.delete-after-commit.enabled`、`write.metadata.compression-codec`、`write.metadata.metrics.*` 之外的 `write.metadata.*`；
   - 检查格式版本是否在 warehouse 允许的范围内；
   - 拒绝 UUID 已被 warehouse 中另一张表（包括已删除的表）占用的 metadata；
   - `overwrite: true` 时，同 UUID 的旧表被替换，表 id 保持不变，文件不删；
   - S3 warehouse 默认只接受 `s3://`。`s3a://` 和 `s3n://` 需要在存储配置里设 `allow-alternative-protocols: true`。
3. **rdl 现有的 warehouse `lake`**（由 `rdl init` 创建）的存储配置是桶 `lake`、无 key 前缀、endpoint 为容器内 RustFS。它覆盖整个 `lake` 桶，所以源桶也叫 `lake` 的表可以直接注册进它。
4. **iceberg-rust 0.11**：
   - `RestCatalog::register_table` 存在，但把 `overwrite` 写死为 `false`（`main` 分支同样如此）。增量同步需要 `overwrite: true`，所以注册改为直接调用 REST 接口，用 rdl 已有的 `reqwest`。已起草上游 issue：`docs/upstream/iceberg-rust-rest-register-overwrite.md`。
   - 遍历表引用的全部文件可以用公开 API 完成：`Table::manifest_list_reader`、`Table::manifest_reader`、`TableMetadata::metadata_log`、`statistics_iter`、`partition_statistics_iter`。上游 `catalog/utils.rs` 中的 `drop_table_data`（purge）就是按这个顺序枚举文件的，可以照抄。
   - `StaticTable::from_metadata_file` 可以绕过 catalog，直接按 metadata 路径和 FileIO 打开源表，供校验读源数据。
   - OpenDAL S3 存储接受 `s3`、`s3a`、`s3n` 三种 scheme。
5. **HMS 发现**：Iceberg 表在 HMS 里是一张普通 Hive 表，参数中 `table_type=ICEBERG`（大小写不敏感），`metadata_location` 指向当前 metadata.json。`iceberg-catalog-hms 0.11` 的 `list_tables` 会返回库里所有表（含非 Iceberg 表），`load_table` 则从参数里取 `metadata_location`。它基于 `hive_metastore` crate（volo-thrift）。iceberg-rust 自己的 HMS 测试镜像就是 `apache/hive:3.1.3`，与 J 栈相同。

## 决策与取舍

### D1 路径处理：同名复制、路径重写、原地注册

| 方案 | 做法 | 优点 | 缺点 |
| --- | --- | --- | --- |
| **A 同名复制（选定）** | 在 RustFS 上建同名桶，按原 key 逐字节复制，然后注册原 metadata 路径 | 元数据零改动；快照 id、metadata-location、文件字节完全一致，校验最简单；复制可续跑 | 目标桶名和前缀必须与源相同 |
| B 路径重写 | 复制时改写 metadata.json、manifest list、manifest（Avro）、position delete 文件（Parquet，含 `file_path` 列）和统计文件中的路径前缀，相当于 Iceberg Java 的 `RewriteTablePath` | 可以换桶名或前缀 | iceberg-rust 没有对应实现，要自己重写 Avro 和 Parquet；文件长度和 manifest 统计会变，正确性面大 |
| C 原地注册 | 新建一个 Lakekeeper warehouse 指向旧 MinIO，只注册不复制 | 几秒完成，可随时回退 | 仍依赖 MinIO（上游已归档）；HMS 和 Lakekeeper 同时指向同一批活文件，两边都提交会丢提交或损坏表；Lakekeeper 容器要能访问 MinIO 网络 |

**结论（开发者 2026-12-08 确认）：** v1.1 只做 A。B 推迟到 v1.2，作为候选：计划阶段把需要换桶名或前缀的表标为 `blocked: bucket-rename-unsupported`。C 不做，列为后续可选。

### D2 HMS 发现方式

| 方案 | 说明 | 取舍 |
| --- | --- | --- |
| **Thrift 客户端（选定）** | 用 `hive_metastore` crate 调用 `get_all_databases`、`get_all_tables`、`get_table`，读表参数 | 标准接口，与 iceberg-rust 的 HMS catalog 同源，已在 HMS 3.1.3 上测过；需要新增依赖（volo、pilota），Windows 和 macOS 上能否编译要在 T27 实测 |
| 直连 HMS 后端数据库 | 用 `tokio-postgres` 查 `DBS`、`TBLS`、`TABLE_PARAMS` | 不引入 Thrift，但与 HMS schema 版本耦合，还需要数据库凭据 |
| 借 Spark 执行 `SHOW TABLES` | | 迁移工具要带 JVM，违背项目目标 |

另外提供不依赖 HMS 的输入 `--tables-file`：每行 `db.table <metadata-location>`。没有 Thrift 访问权限，或者源是 Glue 之类其他 catalog 导出的列表时，可以用它。D2 结论：Thrift 为主，`--tables-file` 兜底。

### D3 复制范围：可达文件集还是整个前缀

| 方案 | 取舍 |
| --- | --- |
| **可达文件集（选定）** | 从选定的 metadata.json 出发，枚举所有保留快照的 manifest list、manifest，以及其中状态为 ADDED/EXISTING 的数据文件和删除文件，再加上统计文件、分区统计文件和当前 metadata.json。只复制有用的文件，孤儿文件不复制；还能发现跨桶引用（标为 blocked）和缺失的文件 |
| 按表 location 前缀整体复制 | 实现最简单；但会带上孤儿文件和失败写入的残留，若数据不在表 location 下还会漏掉文件 |

metadata-log 中的历史 metadata.json 不是读表所必需的，按“尽力复制”处理：存在就复制，缺失只记警告。

### D4 注册调用

直接调用 `POST /catalog/v1/{warehouse-id}/namespaces/{ns}/register`，不用 `RestCatalog::register_table`，因为后者不能传 `overwrite: true`（事实 4）。warehouse id 的取法与 `rdl-init` 相同。

### D5 校验引擎

| 方案 | 取舍 |
| --- | --- |
| **两侧都用 iceberg-rust/DataFusion（选定）** | 源侧用 `StaticTable` 直接读源存储上的 metadata，目标侧用 `rdl sql` 的 catalog。同一引擎排除了引擎差异，只检测复制和注册是否出错；不需要 JVM |
| 源侧用 Spark | 能发现引擎语义差异，但工具要依赖 JVM 和源端的 Spark |

端到端测试（T28）额外用 J 栈的 Spark 交叉核对行数，覆盖“Spark 写的 position delete 被 iceberg-rust 正确应用”这一类引擎差异。工具本身不依赖 Spark。

### D6 状态与续跑

- **以目标端为准，计划文件为辅。** 数据和元数据文件不可变（每次写入都产生新文件名），所以目标上“同 key、同大小”的对象视为已复制，跳过；`--verify-checksums` 会再比对两侧 SHA-256。
- 已注册的判断：目标表存在，且 `metadata-location` 与计划中相同。
- 另写一个追加式日志 `<plan>.journal.jsonl`，只用于报告进度和统计，续跑的正确性不依赖它。日志丢失后重跑结果相同，只是要多做一遍 HEAD。

### D7 切换一致性

工具不能阻止源端继续写入，所以采用“可多次增量同步，最后在冻结后同步一次”的流程（见“切换流程”）。计划记录每张表的源 `metadata_location`。执行时会重新读取 HMS：

- 源已前进（`metadata_location` 与计划不同）→ 该表标为 `stale`，不注册，提示重新生成计划。重新生成后只需复制新增文件。
- 目标已有同 UUID 的表，且其 `metadata-location` 出现在新源 metadata 的 `metadata-log` 中（说明目标只是源的一个旧版本，没有被写过）→ 用 `overwrite: true` 前移。
- 目标的 `metadata-location` 不在源的历史中（目标已经被 DataFusion、RisingWave 或 compactor 写过，或者源端的 metadata-log 被截断）→ 标为 `diverged`，不覆盖，交给用户处理。

## 架构

新 crate `crates/rdl-migrate`（库，用 `thiserror`），CLI 部分放在 `crates/rdl-cli/src/migrate.rs`（用 `anyhow`）。

```
            rdl migrate plan / run / validate / status
                              │
   ┌──────────── rdl-migrate ─┴──────────────────────────────┐
   │ source::hms  (Thrift)      source::list (--tables-file) │
   │ inventory    (iceberg-rust: 可达文件集)                  │
   │ plan         (分类、冲突检查、动作列表，JSON)              │
   │ copy         (aws-sdk-s3 GET→PUT，并发，可续跑)           │
   │ register     (reqwest → Lakekeeper REST)                │
   │ validate     (iceberg-rust/DataFusion 两侧对比，T28)       │
   └──────────────────────────────────────────────────────────┘
        │ 只读                     │ 写
        ▼                          ▼
   HMS + 源 S3 (MinIO)        RustFS + Lakekeeper
```

- **源 S3 客户端：** `aws-sdk-s3`（`rdl-common` 已依赖），path-style，endpoint 和凭据来自参数和环境变量。
- **目标：** 沿用 `rdl_common::Config`（`.env`）中的 RustFS 和 Lakekeeper 地址与凭据。
- **新桶、新 warehouse：** 源桶 `B` 不是 `lake` 时，在 RustFS 上建桶 `B`，并在 Lakekeeper 建 warehouse `B`。存储配置与 `rdl init` 创建的 `lake` 相同，只换桶名。复用 `rdl-init` 的幂等创建逻辑，需要给它增加一个桶名参数。
- **namespace 映射：** HMS 库 `db` 对应 Lakekeeper namespace `db`（单层）。`--namespace-map db=ns` 可以改名。namespace 不存在时创建。

## 表的分类（计划阶段）

计划对 HMS 中的**每一张**表给出一个状态，不会遗漏：

| 状态 | 含义 | 执行时 |
| --- | --- | --- |
| `ready` | Iceberg 表，可迁移 | 复制并注册 |
| `already-migrated` | 目标已有同 UUID 的表，`metadata-location` 相同 | 跳过（只补齐缺失的对象） |
| `resync` | 目标是源的旧版本（D7） | 复制增量，带 `overwrite` 注册 |
| `blocked` | Iceberg 表，但不能迁移；附原因码 | 跳过 |
| `skipped-non-iceberg` | 非 Iceberg 的 Hive 表，附 `table_type`、存储格式（InputFormat/SerDe）、location | 跳过 |
| `skipped-view` | Hive 视图（`VIRTUAL_VIEW`）或 Iceberg 视图 | 跳过 |
| `filtered` | 被 `--include`/`--exclude` 排除 | 跳过 |

`blocked` 原因码（不能临时编造，新增要写进设计）：

| 原因码 | 触发条件 |
| --- | --- |
| `unsupported-property:<key>` | 含 Lakekeeper 拒绝的属性（事实 2） |
| `alt-scheme` | 路径为 `s3a://` 或 `s3n://`，且没有加 `--allow-alternative-schemes`（T28 支持） |
| `non-s3-scheme` | 路径不是 S3 系 scheme（如 `hdfs://`、`file://`） |
| `multi-bucket` | 表引用的文件跨多个桶 |
| `bucket-rename-unsupported` | 用户要求的目标桶名与源不同（D1，v1.2） |
| `format-version` | 格式版本不在目标 warehouse 的允许范围内 |
| `encrypted` | 表使用了 Iceberg 加密 |
| `name-conflict` | 目标已有同名但不同 UUID 的表 |
| `uuid-conflict` | 目标 warehouse 中别的名字（或已删除的表）占用了同一 UUID |
| `diverged` | 目标表不是源的祖先版本（D7） |
| `missing-source-object` | 可达文件在源存储上不存在 |
| `source-unreadable:<detail>` | metadata、manifest 读不了或解析失败 |

非 Iceberg 表的报告：`plan` 的终端输出末尾单独一节 “Not migrated (non-Iceberg)”，逐表列出 `db.table`、`table_type`、格式和 location，并提示可以先在 Spark 里用 Iceberg 的 `CALL <catalog>.system.migrate(...)` 或 `snapshot(...)` 转成 Iceberg 表，再运行 `rdl migrate`。JSON 计划里这些表也完整保留。它们不影响退出码，除非加了 `--fail-on-skipped`。

## CLI

```
rdl migrate plan    --hms-uri thrift://HOST:9083 | --tables-file FILE
                    --source-s3-endpoint URL [--source-region us-east-1] [--source-virtual-host-style]
                    [--include 'db.*'] [--exclude 'db.tmp_*'] [--namespace-map db=ns]...
                    [--out migrate-plan.json] [--json] [--fail-on-skipped]
rdl migrate run     migrate-plan.json [--dry-run] [--concurrency 8] [--verify-checksums] [--json]
rdl migrate validate migrate-plan.json [--level metadata|count|sample] [--snapshots 3]
                    [--queries FILE.sql]... [--json]                                   # T28
rdl migrate status  migrate-plan.json [--json]                                         # T28
```

- **源凭据** 只从环境变量读：`RDL_MIGRATE_SOURCE_ACCESS_KEY_ID`、`RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY`（以及可选的 `RDL_MIGRATE_SOURCE_SESSION_TOKEN`）。不接受命令行参数传入，也不写进计划文件和日志。
- **`plan` 完全只读**，对源和目标都不写。它就是迁移的 dry-run，输出人能读的摘要和 JSON 计划。计划内容包括：每张表的分类、源 metadata 路径、快照数、对象数和字节数、要建的桶、warehouse 和 namespace、冲突。
- **`run --dry-run`** 重新读取 HMS 和目标状态，按当前状态打印将执行的动作（会复制多少对象、多少字节，会建哪些桶、warehouse、namespace，会注册哪些表），不做任何写入。
- **`run` 的执行顺序**（每张表）：
  1. 重新读 HMS，与计划比对，判断是否 `stale`；
  2. 建桶、warehouse、namespace（幂等）；
  3. 复制可达文件，顺序为数据文件和删除文件 → manifest → manifest list → 统计文件 → 历史 metadata（尽力）→ 当前 metadata.json；
  4. 全部成功后才注册。

  这个顺序保证：任何时刻中断，目标上都不会出现“已注册但引用了缺失文件”的表。
- **大文件**：超过 64 MiB 的对象用分片上传（16 MiB 一片），否则一次 PUT。复制后用 HEAD 核对大小。
- **退出码**：`0` 表示所有 ready、resync 的表都完成；`2` 表示部分表为 blocked、stale 或 diverged，其余已完成；`1` 表示出错。
- **可测性**：仅供集成测试使用的环境变量 `RDL_MIGRATE_FAIL_AFTER_OBJECTS=N`，复制 N 个对象后模拟失败退出，用来验证续跑。它要在代码和 `--help` 之外的开发文档中注明“仅测试用”。

## 校验（T28）

| 级别 | 内容 | 通过条件 |
| --- | --- | --- |
| `metadata` | 目标 loadTable 与源 metadata 比对：table UUID、`current-snapshot-id`、快照 id 集合、refs（branch/tag）、当前 schema id、默认分区规格 id、`metadata-location` | 完全相等 |
| `count` | 在 `metadata` 之上：当前快照和最近 `--snapshots N` 个快照（默认 3）分别在源、目标两侧计 `count(*)`（已应用删除文件） | 两侧相等。快照摘要里的 `total-records` 仅作参考，不参与判定，因为有 position delete 时它不等于实际行数 |
| `sample`（默认） | 在 `count` 之上：按 schema 自动生成指纹查询，对每个基本类型列算 `count(col)`、`min`、`max`，对数值列算 `sum`；另外可以用 `--queries` 传入用户 SQL，两侧各跑一遍 | 用 T08 的比对器（`rdl_bench::compare`，浮点容差 1e-6）比较，全部一致 |

源侧读法：用 `StaticTable::from_metadata_file`，配上源 S3 的 FileIO，注册到一个独立的 DataFusion 会话。目标侧读法：用 `rdl sql` 的 Lakekeeper catalog。结果写入 `<plan>.validation.json`，有任何不一致时退出码非 0。

## 切换流程（写进 README，T28）

1. `rdl up`（不需要 `--seed`）。
2. `rdl migrate plan ...`：审阅非 Iceberg 表清单和 blocked 原因。
3. `rdl migrate run plan.json`：J 栈可以照常运行，先完成大部分复制。
4. 停止源端所有写入（Spark 作业、流作业、维护任务）。
5. 重新执行 `rdl migrate plan` 和 `rdl migrate run`，只做增量复制，表以 `resync` 前移。
6. `rdl migrate validate plan.json`。
7. 把读写切到 rustdatalake。源端数据保留到用户自行确认可以删除为止；工具不删除源数据。

回退：第 7 步之前，源一直未被改动，直接回到 J 栈即可。第 7 步之后，目标上的新提交不会回写到源。

## 任务拆分

| 卡 | 内容 | 前置 |
| --- | --- | --- |
| T27 迁移核心 | `rdl-migrate` crate：HMS 发现、`--tables-file`、可达文件枚举、计划与分类、复制、注册、续跑与增量同步、`plan`/`run`/`run --dry-run`；e2e `it_migrate`（以 J 栈为源） | 无 |
| T28 校验与切换 | `validate`、`status`、`--allow-alternative-schemes`（s3a）、README 迁移章节；e2e `it_migrate_validate`（TPC-H SF0.1 + Spark 交叉核对 + 故障注入） | T27 |

## 风险

- **`hive_metastore` 或 volo 在 Windows/macOS 上编译不过：** 发布包覆盖这些平台（T25）。按任务卡的停止规则处理，不静默换方案。
- **iceberg-rust 0.11 读 Spark 写的 v2 position delete、v3 deletion vector 结果不对：** 校验会发现。按停止规则上报，并起草上游 issue，不改查询，也不跳过。
- **源端 metadata-log 被截断**（`write.metadata.previous-versions-max`）：会让 `resync` 退化为 `diverged`。这是保守行为，不改。
- **对象数很多的表**（大量小文件）：HEAD 和 PUT 的开销大。并发度可调；校验阶段的 `--snapshots` 也可调小。
