# v1.1 迁移工具设计：从 J 栈或 Hadoop 栈迁到 rustdatalake

本文是 v1.1 迁移工具 `rdl migrate` 的设计，配套任务卡为：

- `docs/tasks/T27-migrate-core.md`（S3 源核心）；
- `docs/tasks/T28-migrate-validate.md`（校验与切换文档）；
- `docs/tasks/T31-migrate-rewrite.md`（路径重写，含 S3 换桶名和前缀）；
- `docs/tasks/T32-migrate-hdfs.md`（HDFS 源）。

与 `docs/DESIGN.md` 冲突时，以本文和任务卡为准。源码层面的调研证据见 `docs/research.md` 的“v1.1 迁移工具调研”一节（M1–M12）。

## 背景与目标

基准（`results/README.md`）显示，J 栈（MinIO + Hive Metastore + Spark）的资源占用是 R 栈的 3–5 倍，SF10 在默认配置下 OOM。v1.1 的下一个功能是把用户迁到 rustdatalake。开发者真实的旧栈是 Hadoop，表大多在 `hdfs://` 上（开发者 2026-12-08 确认）。所以 v1.1 要同时支持两类源。控制面已降级：Lakekeeper 和 RustFS 都自带 UI。

| | 源 A：J 风格 | 源 B：Hadoop 风格 | 目标：rustdatalake |
| --- | --- | --- | --- |
| Catalog | Hive Metastore（Thrift） | Hive Metastore（Thrift） | Lakekeeper REST catalog（v0.15.1） |
| 存储 | MinIO 或任意 S3 兼容存储 | HDFS（可为 HA nameservice） | RustFS |
| 引擎 | Spark + Iceberg | Spark/Hive + Iceberg | DataFusion（`rdl sql`）、RisingWave、compactor |

**目标**

1. 自动发现 HMS 里的 Iceberg 表，注册进 Lakekeeper，保留快照历史：快照 id、序列号、schema id、分区规格 id、排序 id、branch/tag 全部不变，数据文件内容不变。
2. 把表引用的文件从源存储复制到 RustFS。路径不变时逐字节复制；路径要变时（`hdfs://` 源，或 S3 换桶名、换前缀），按前缀映射改写元数据，再复制。
3. 校验：快照 id、行数，以及抽样查询结果在源和目标之间一致；路径改写过的表，校验路径映射是否正确。
4. 提供只读的计划（plan）和 dry-run。执行可重复，可从中断处续跑。
5. 非 Iceberg 的 Hive 表不迁移，但要逐表列出并说明原因。
6. 迁移工具本身不依赖 JVM，也不依赖 libhdfs。

**非目标（v1.1）**

- 原地注册：不复制，让 Lakekeeper 直接指向旧存储。见决策 D1。
- 迁移非 Iceberg 的 Hive 表（Parquet/ORC/文本表）、Hive 视图、Iceberg 视图。
- HMS 中的权限、owner、表统计信息和 Hive 列统计。Iceberg 表自身的注释和属性存放在 metadata.json 里，会原样保留。
- 持续双向同步。工具只支持“源冻结后的最后一次增量同步”，不支持两边同时写入。
- 对源做任何写操作。工具对 HMS 和源存储**只读**，不删除、不标记、不修改源上的任何东西。
- 加密表（Iceberg table encryption）：计划阶段标为 blocked。
- **原生 Kerberos（GSSAPI）认证。** 开启 Kerberos 的集群用 Hadoop delegation token 访问 HDFS，用 `--tables-file` 绕过 HMS，见决策 D10（开发者 2026-12-08 确定）。原生 Kerberos 留作后续卡。
- 路径改写时的格式版本 3（deletion vector、row lineage）：标为 blocked，见 D8。格式版本 3 的表在路径不变时照常复制。
- HDFS 透明加密区（KMS）里的表：读不出明文时归入 `source-unreadable`，不专门支持。

## 关键事实（决定方案的约束）

以下每条都已在源码中核实，出处见 `docs/research.md` 的 M1–M12。

1. **Iceberg 元数据里的路径是绝对 URI，S3 路径不含 endpoint。** metadata.json、manifest list、manifest、position delete 文件里记的是 `s3://lake/hms-warehouse/mig.db/events/data/xxx.parquet` 这样的绝对路径，S3 endpoint 是 FileIO 的配置，不写进元数据。所以 S3 源只要按**相同的桶名和 key** 复制到 RustFS，所有元数据文件都可以逐字节原样使用。HDFS 路径形如 `hdfs://nameservice1/warehouse/mig.db/events/...`，authority 是 namenode 或 nameservice，不可能原样落到 S3 上，必须改写。
2. **Lakekeeper 的 register 接口**（`POST /catalog/v1/{warehouse-id}/namespaces/{ns}/register`，请求体 `{name, metadata-location, overwrite}`）在 v0.15.1 中会：
   - 要求 metadata 文件位置和表 location 都在 warehouse 存储配置的基础位置之下（`require_allowed_location`）；
   - **用 warehouse 自己的存储配置读取 metadata 文件**，也就是从 Lakekeeper 容器内访问 RustFS。所以必须先复制，再注册；
   - 拒绝属性中含 `write.data.path`、`write.object-storage.path`、`write.folder-storage.path`，以及除 `write.metadata.previous-versions-max`、`write.metadata.delete-after-commit.enabled`、`write.metadata.compression-codec`、`write.metadata.metrics.*` 之外的 `write.metadata.*`；
   - 检查格式版本是否在 warehouse 允许的范围内；
   - 拒绝 UUID 已被 warehouse 中另一张表（包括已删除的表）占用的 metadata；
   - `overwrite: true` 时，同 UUID 的旧表被替换，表 id 保持不变，文件不删；
   - S3 warehouse 默认只接受 `s3://`。`s3a://` 和 `s3n://` 需要在存储配置里设 `allow-alternative-protocols: true`。
   - Lakekeeper 的存储配置只有 ADLS、OneLake、S3、STACKIT、GCS，没有 HDFS。所以 `hdfs://` 路径的表不能注册，只能改写成 `s3://` 后再注册。
3. **rdl 现有的 warehouse `lake`**（由 `rdl init` 创建）的存储配置是桶 `lake`、无 key 前缀、endpoint 为容器内 RustFS。它覆盖整个 `lake` 桶，所以落在 `s3://lake/...` 下的表可以直接注册进它。
4. **iceberg-rust 0.11 的读取与注册：**
   - `RestCatalog::register_table` 存在，但把 `overwrite` 写死为 `false`（`main` 分支同样如此）。增量同步需要 `overwrite: true`，所以注册改为直接调用 REST 接口，用 rdl 已有的 `reqwest`。已起草上游 issue：`docs/upstream/iceberg-rust-rest-register-overwrite.md`。
   - 枚举表引用的全部文件可以用公开 API 完成：`Table::manifest_list_reader`、`Table::manifest_reader`、`TableMetadata::metadata_log`、`statistics_iter`、`partition_statistics_iter`。上游 `catalog/utils.rs` 中的 `drop_table_data`（purge）就是按这个顺序枚举文件的，可以照抄。
   - `StaticTable::from_metadata_file` 可以绕过 catalog，直接按 metadata 路径和 FileIO 打开源表，供校验读源数据。
   - FileIO 的存储是可插拔的（`iceberg::io::Storage` / `StorageFactory` trait）。`iceberg-storage-opendal 0.11` 只带 S3、GCS、OSS、ADLS、本地和内存存储，没有 HDFS，所以 HDFS 存储要由 rdl 自己实现这个 trait（D9）。OpenDAL S3 存储接受 `s3`、`s3a`、`s3n` 三种 scheme。
5. **iceberg-rust 0.11 的写入能力（路径改写用）：**
   - `ManifestWriterBuilder` 和 `ManifestWriter` 是公开的。公开方法 `add_file`、`add_existing_file`、`add_delete_file` 能按条目原来的状态（ADDED/EXISTING/DELETED）、快照 id、数据序列号和文件序列号写出条目，`write_manifest_file` 返回带新 `manifest_length` 的 `ManifestFile`。
   - `ManifestListWriter::v1/v2/v3` 和 `add_manifests` 是公开的。传入的 `ManifestFile` 如果已经带有序列号，就原样保留，不会重新分配。
   - `DataFileBuilder` 的 setter 是公开的，可以按原条目逐字段复制并只换 `file_path`。
   - 不需要自己写 Avro 编码器；但 v1 表的 EXISTING 条目没有序列号，而 `add_existing_file` 要求有。这一点要在 T31 中实测，见 D8。
   - `iceberg::puffin::PuffinReader` / `PuffinWriter` 是公开的。
   - position delete 的 Parquet 文件用 `parquet` / `arrow` crate 直接读写，iceberg-rust 不需要提供专门的 API。
6. **Iceberg Java 的 `RewriteTablePath`**（1.12.0）是路径改写的参考语义：
   - 按 `sourcePrefix → targetPrefix` 做前缀替换，要求每个路径都在源前缀之下，否则报错；
   - metadata.json 中改写 `location`、各快照的 `manifest-list`、`metadata-log`、统计文件和分区统计文件路径，以及 `write.data.path`、`write.object-storage.path`、`write.folder-storage.path`、`write.metadata.path` 这几个属性；快照、序列号、schema、规格、refs、snapshot-log 原样保留；
   - manifest list 中改写每个 manifest 的路径和 `manifest_length`，其余字段原样复制；
   - manifest 中按条目原状态写出：ADDED 用 `add`，EXISTING 用 `existing(file, snapshotId, dataSeq, fileSeq)`，DELETED 用 `delete(file, dataSeq, fileSeq)`；
   - position delete 文件逐行改写 `file_path` 列，含 `row` 列数据的文件直接报错；改写后用新文件大小，`file_path` 列的上下界只在两者相等时改写，否则置空；
   - equality delete 文件不含路径，原样复制，只改 manifest 里的路径；
   - 统计文件（Puffin 表统计）原样复制，只改 metadata 中的路径，并检查大小不变；
   - deletion vector（v3 Puffin）改写 blob 属性 `referenced-data-file`；
   - 改写后的文件先写到 staging 目录，在目标前缀下保留原相对路径和文件名；
   - 增量模式只改写新增的 metadata 文件。

   rdl 的实现照这套语义，不同之处见 D8。
7. **HDFS 客户端（不用 JVM、不用 libhdfs）：**
   - `hdfs-native`（纯 Rust，0.15.x）：CI 覆盖 Linux、macOS、Windows；支持 HA nameservice（`dfs.ha.namenodes.*`、`dfs.namenode.rpc-address.*`）、observer 读、ViewFS、RBF；自动读取 `HADOOP_CONF_DIR` 下的 `core-site.xml` 和 `hdfs-site.xml`。
   - `hdfs-native` 的 Kerberos（SASL GSSAPI）在运行时动态加载 `libgssapi_krb5`，Windows 上加载 MIT Kerberos 的 `gssapi64.dll`。它还支持 delegation token（DIGEST-MD5），以及通过 `HADOOP_TOKEN_FILE_LOCATION` 读取 Hadoop 凭据文件。
   - OpenDAL `services-hdfs-native`（0.58）是对 `hdfs-native ^0.13` 的封装，版本落后，只暴露 `name_node` 和透传选项。
   - OpenDAL `services-webhdfs`（0.58）走 HTTP：只有一个 `endpoint`，没有 HA 故障切换；认证只有 `user.name` 和 delegation token，没有 SPNEGO；数据由 namenode 重定向到 datanode 的 HTTP 端口传输。
8. **HMS 客户端：** `hive_metastore` 0.4.0（2026-12-04 发布）改成了纯 Rust 实现，不再依赖 volo/pilota，也不需要 C 编译器。
   - 核心 crate 在 Linux、macOS、Windows 上都是 Tier 1，测试覆盖 HMS 2.3.7、3.1.3、4.0.0；
   - 支持多 URI 故障切换和 SASL PLAIN；
   - Kerberos 放在单独的 `hive_metastore_kerberos` crate，链接系统 GSSAPI，只在 Linux 上可用，macOS 和 Windows 上返回 `UnsupportedMechanism`；
   - `iceberg-catalog-hms 0.11` 仍依赖 `hive_metastore ^0.2`。
9. **HMS 发现**：Iceberg 表在 HMS 里是一张普通 Hive 表，参数中 `table_type=ICEBERG`（大小写不敏感），`metadata_location` 指向当前 metadata.json。iceberg-rust 自己的 HMS 测试镜像就是 `apache/hive:3.1.3`，与 J 栈相同。

## 决策与取舍

### D1 路径处理：同名复制、路径重写、原地注册

| 方案 | 做法 | 优点 | 缺点 |
| --- | --- | --- | --- |
| **A 同名复制（选定，S3 源默认）** | 在 RustFS 上建同名桶，按原 key 逐字节复制，然后注册原 metadata 路径 | 元数据零改动；快照 id、metadata-location 和文件字节完全一致，校验最简单 | 目标桶名和前缀必须与源相同；HDFS 源用不了 |
| **B 路径重写（选定，HDFS 源必用，S3 源可选）** | 按前缀映射改写 metadata.json、manifest list、manifest、position delete 文件和统计文件中的路径，写成新文件；数据文件和 equality delete 文件逐字节复制 | 能迁 HDFS；S3 源也能换桶名、换前缀 | 改写面大：Avro 和 Parquet 都要重写，manifest 长度和文件大小会变，校验不能再逐字节比 metadata-location |
| C 原地注册 | 新建一个 Lakekeeper warehouse 指向旧 MinIO，只注册不复制 | 几秒完成，可随时回退 | 仍依赖 MinIO（上游已归档）；HDFS 根本不行；HMS 和 Lakekeeper 同时指向同一批活文件，两边都提交会丢提交或损坏表 |

**结论：**

- 开发者 2026-12-08 先确定 v1.1 做 A、不做 C。
- 同日开发者把 B 提前到 v1.1，原因是真实旧栈在 HDFS 上。
- 映射用 `--map-prefix SRC=DST`（可重复），按最长前缀匹配。DST 必须是 `s3://` 前缀。
- S3 源不加 `--map-prefix` 时，映射是恒等的，走 A，不改写任何文件。
- **原因码 `bucket-rename-unsupported` 取消。** S3 源要换桶名或前缀时，用同一套改写机制处理（T31）。T31 合并之前，这类表和 HDFS 表在计划中标为 `blocked: rewrite-required`；合并之后，原因码不变，只在用户没有给出映射时才出现。

### D2 HMS 发现方式

| 方案 | 说明 | 取舍 |
| --- | --- | --- |
| **Thrift 客户端 `hive_metastore` 0.4（选定）** | 调用 `get_all_databases`、`get_all_tables`、`get_table`，读表参数 | 纯 Rust，三个平台都是 Tier 1，测过 HMS 3.1.3；支持多 URI HA 和 SASL PLAIN。不经 `iceberg-catalog-hms`，因为它锁定 0.2，且不暴露原始参数 |
| 直连 HMS 后端数据库 | 用 `tokio-postgres` 查 `DBS`、`TBLS`、`TABLE_PARAMS` | 不需要 Thrift，但与 HMS schema 版本耦合，还要数据库凭据。只作为生成 `--tables-file` 的配方写进文档 |
| 借 Spark 执行 `SHOW TABLES` | | 迁移工具要带 JVM，违背目标 6 |

另外提供不依赖 HMS 的输入 `--tables-file`：每行 `db.table <metadata-location>`。适用情况：没有 Thrift 访问权限、HMS 开启了 Kerberos（D10）、或者源是 Glue 之类其他 catalog 导出的列表。README 给出两种生成方法：

- Spark SQL 配方；
- 直接查 HMS 后端库的 SQL 配方（`TBLS` 关联 `DBS` 和 `TABLE_PARAMS`，取 `metadata_location`）。

D2 结论：Thrift 为主，`--tables-file` 兜底。

### D3 复制范围：可达文件集还是整个前缀

| 方案 | 取舍 |
| --- | --- |
| **可达文件集（选定）** | 从选定的 metadata.json 出发，枚举所有保留快照的 manifest list、manifest，以及其中状态为 ADDED/EXISTING 的数据文件和删除文件，再加上统计文件、分区统计文件和当前 metadata.json。只复制有用的文件，孤儿文件不复制；还能发现落在映射之外的路径（标为 blocked）和缺失的文件 |
| 按表 location 前缀整体复制 | 实现最简单；但会带上孤儿文件和失败写入的残留，若数据不在表 location 下还会漏掉文件 |

metadata-log 中的历史 metadata.json 不是读表所必需的，按“尽力复制”处理：存在就复制（需要改写时就改写），缺失只记警告。

### D4 注册调用

直接调用 `POST /catalog/v1/{warehouse-id}/namespaces/{ns}/register`，不用 `RestCatalog::register_table`，因为后者不能传 `overwrite: true`（事实 4）。warehouse id 的取法与 `rdl-init` 相同。

### D5 校验引擎

| 方案 | 取舍 |
| --- | --- |
| **两侧都用 iceberg-rust/DataFusion（选定）** | 源侧用 `StaticTable` 直接读源存储上的 metadata（S3 用 OpenDAL，HDFS 用 D9 的存储实现），目标侧用 `rdl sql` 的 catalog。用同一个引擎可以排除引擎差异，只检测复制、改写和注册是否出错；不需要 JVM |
| 源侧用 Spark | 能发现引擎语义差异，但工具要依赖 JVM 和源端的 Spark |

端到端测试（T28、T32）额外用 Spark 交叉核对行数，覆盖“Spark 写的 position delete 被 iceberg-rust 正确应用”这一类引擎差异。工具本身不依赖 Spark。

### D6 状态与续跑

- **以目标端为准，计划文件为辅。**
- **原样复制的对象：**
  - 源文件不可变，每次写入都产生新文件名。所以目标上“同 key、同大小”的对象视为已复制，跳过。`--verify-checksums` 会再比对两侧 SHA-256。
  - 目标上同 key 但**大小不同**的对象不是“已复制”，而是冲突。该表标为 `blocked: target-object-conflict`，列出冲突的 key 和两侧大小，**绝不覆盖**。这种情况说明目标桶里已经有别的东西，例如手工上传的文件、另一张表，或者源上同名文件被就地改写过。
- **改写生成的对象**（metadata.json、manifest list、manifest、position delete）：
  - 每次改写的字节可能不同，例如 Avro 的同步标记是随机的，所以不能用大小判断。
  - 写入时带上对象元数据 `x-amz-meta-rdl-migrate-source`（源路径）和 `x-amz-meta-rdl-migrate-table-uuid`。
  - 目标上已有同 key 对象时：这两个值都与本次相同，就当作本工具先前写的，跳过并沿用它的实际长度；否则同样标为 `target-object-conflict`。
- **已注册的判断：** 目标表存在，且 `metadata-location` 等于计划中“映射后”的位置。恒等映射下就是源位置。
- **日志：** 另写一个追加式日志 `<plan>.journal.jsonl`，只用于报告进度和统计，续跑的正确性不依赖它。日志丢失后重跑，结果相同，只是要多做一遍 HEAD。

### D7 切换一致性

工具不能阻止源端继续写入，所以采用“可多次增量同步，最后在冻结后同步一次”的流程（见“切换流程”）。计划记录每张表的源 `metadata_location`。执行时会重新读取 HMS：

- 源已前进（`metadata_location` 与计划不同）→ 该表标为 `stale`，不注册，提示重新生成计划。重新生成后只需复制新增文件。
- 目标已有同 UUID 的表，且其 `metadata-location` 是新源 metadata 的 `metadata-log` 中某一项映射后的位置（说明目标只是源的一个旧版本，没有被写过）→ 用 `overwrite: true` 前移。
- 目标的 `metadata-location` 不在源的历史中（目标已经被 DataFusion、RisingWave 或 compactor 写过，或者源端的 metadata-log 被截断）→ 标为 `diverged`，不覆盖，交给用户处理。

### D8 路径改写的实现（T31）

**映射。** `--map-prefix SRC=DST` 可重复给出，按最长前缀匹配；匹配时按路径分段，`s3://a/b` 不匹配 `s3://a/bc`，与 Java 的 `relativize` 相同。

- 表引用的任何路径都必须落在某个 SRC 之下，否则该表标为 `blocked: unmapped-path`；
- 映射后的全部路径必须落在同一个目标桶里，否则标为 `multi-bucket`；
- 目标桶决定 warehouse，见“架构”一节。

**改写哪些文件、改什么、保留什么：**

| 文件 | 改写内容 | 保持不变 |
| --- | --- | --- |
| metadata.json（当前和 metadata-log 中的历史版本） | `location`；每个快照的 `manifest-list`；`metadata-log[].metadata-file`；`statistics[].statistics-path`；`partition-statistics[].statistics-path`；属性 `write.data.path`、`write.object-storage.path`、`write.folder-storage.path`、`write.metadata.path` | 其余字段逐字段保留，包括未知字段：在 `serde_json::Value` 上改写，不经过 `TableMetadata` 反序列化再序列化。写完后再用 `TableMetadata` 解析一遍，确认合法 |
| manifest list（Avro） | 每个 manifest 的 `manifest_path` 和 `manifest_length`（取改写后 manifest 的实际长度） | 快照 id、父快照 id、序列号、`min_sequence_number`、`added_snapshot_id`、各计数、分区摘要、`key_metadata` |
| manifest（Avro） | 每个条目的 `file_path`；position delete 条目还要改 `file_size_in_bytes`、`file_path` 列（字段 id 2147483546）的上下界和 `referenced_data_file` | 条目状态、快照 id、数据序列号和文件序列号、分区值、其余指标、`split_offsets`、`equality_ids`、`sort_order_id`；manifest 元数据（schema、分区规格、格式版本、内容类型） |
| position delete 文件（Parquet） | 逐行把 `file_path` 列映射成新路径 | `pos` 列和行的顺序；Parquet schema 及字段 id；压缩方式 |
| 统计文件、分区统计文件（Puffin、Parquet） | 不改内容，原样复制；只改 metadata.json 中的路径 | 大小，复制后核对 |
| 数据文件、equality delete 文件 | 不改，原样复制到映射后的 key | 全部字节 |

**与 Java `RewriteTablePath` 的不同之处：**

1. **改写的新文件名。** 每个改写生成的文件在目标前缀下沿用原相对路径和文件名，这和 Java 一样。因为前缀变了，所以每个文件的绝对路径都是新的：工具从不写源，目标上已存在的对象按 D6 处理，不覆盖。
2. **position delete 的 `referenced_data_file`。** 只要它有值、并且落在某个 SRC 之下，就映射。Java 1.12 只对 DV 这样做。v2 的 position delete 如果带了这个字段而不改写，就会指向旧路径。**T31 核实（Spark 4.1.4 / Iceberg 1.12.0）：对 Spark 写的表不成立。** Spark 对 v2 MoR 表（DELETE + UPDATE）写出的 position delete 条目 `referenced_data_file` 为空，`rewrite_table_path` 之后也为空，不存在指向旧前缀的情况，因此不起草上游 issue。rdl 对有值的情况仍照常映射（单元测试覆盖），以防其他写入方写了这个字段。
3. **增量改写时沿用旧 manifest 的长度。** 新快照的 manifest list 里有一些 manifest 在前一次运行时已经改写过，它们的 `manifest_length` 要取目标上实际对象的长度（先 HEAD 一次，或者从日志里取），不能沿用源长度。Java 增量模式对这类 manifest 沿用源长度，T31 要验证这是否会导致读错；如果会，起草上游 issue。**T31 调查：未复现，结论待定。** 对 `mig.orders_mor` 以 INSERT 之后的版本为 `start_version` 跑增量 `rewrite_table_path`，新 manifest list 中的 3 个 manifest 在这次增量运行中全部被重新改写，长度等于全量改写后的长度（如 7031，源 7032），没有出现沿用源长度的 manifest，所以既未证实也未否定，不起草上游 issue。rdl 按本点实现：已改写的 manifest 长度取目标上的实际长度（集成测试第 10 步覆盖）。
4. **position delete 带 `row` 列：** 标为 `blocked: rewrite-unsupported:pos-delete-row-data`，而不是运行时报错。
5. **格式版本 3：** 需要改写时，标为 `blocked: rewrite-unsupported:format-v3`。原因有两个：一是 v3 的 `ManifestListWriter` 会为没有 `first_row_id` 的 data manifest 分配行 id，有改变 row lineage 的风险；二是 DV 的改写没有 e2e 覆盖。v3 表在恒等映射下照常复制。
6. **v1 表的 EXISTING 条目：** 公开的 `add_existing_file` 要求条目带文件序列号，而 v1 条目没有。T31 先实测：如果写不出与源等价的 v1 manifest，v1 表就标为 `blocked: rewrite-unsupported:format-v1`，在报告里说明，并起草 iceberg-rust 上游 issue。不要绕开公开 API 自己拼 Avro。**T31 核实：可以写出等价的 v1 manifest，不启用 `format-v1`。** iceberg-rust 0.11 解析 v1 条目时把两个序列号都读成 0，按这个值传给 `add_existing_file` 即可；v1 manifest 的 schema 不含序列号，写出的文件读回后与源一致。Spark 用 `rewrite_manifests` 加分区删除产生的 v1 表（EXISTING 3 条、DELETED 1 条）改写后通过读回检查，`rdl sql` 和 Iceberg Java 的行数都与源相同。

**正确性检查（改写器内建，不依赖 T28）：**

1. 每个改写出来的 manifest 写完后，用 iceberg-rust 读回来；
2. 逐条与源条目比较：状态、快照 id、两个序列号、记录数、分区值相等，路径等于映射后的路径；
3. 每个 manifest list 读回后，逐项比较同样的字段，长度等于目标对象的实际大小；
4. 任何不等都使这张表失败，不注册。

### D9 HDFS 源（T32）

| 方案 | Windows/macOS 编译 | HA namenode | Kerberos | 取舍 |
| --- | --- | --- | --- | --- |
| **`hdfs-native` 直接用（选定）** | 纯 Rust，上游 CI 覆盖三个平台；默认构建使用仓库内预生成的 protobuf 代码，不需要 protoc 和 C++ 编译器 | 支持：读 `hdfs-site.xml` 中的 nameservice 和 failover 配置，含 observer 读 | GSSAPI 在运行时动态加载；delegation token 和凭据文件不需要任何本地库 | 功能最全；版本由我们控制（0.15.x），可以直接使用 token 相关 API |
| OpenDAL `services-hdfs-native` | 同上 | 同上，但只能经 `options` 透传 | 同上 | 锁定 `hdfs-native ^0.13`，版本落后；多一层封装，没有带来好处 |
| OpenDAL `services-webhdfs` | 纯 HTTP，没有问题 | 不支持：只能填一个 endpoint，要依赖 HttpFS 或 Router 来做 HA | 不支持 SPNEGO；只能用现成的 delegation token | 需要 namenode 和 datanode 的 HTTP 端口都能访问；吞吐低。不选，作为“只能开 HTTP 端口”时的后备，记在风险里 |
| libhdfs / JNI、`hdfs dfs` 命令 | | | | 要 JVM，违背目标 6，排除 |

**实现：**

- `rdl-migrate` 里定义 `SourceStore` trait（list/head/get，按范围读），有 S3（`aws-sdk-s3`）和 HDFS（`hdfs-native`）两种实现；
- 另外为 HDFS 实现 `iceberg::io::Storage` 和 `StorageFactory`，按 scheme 分派，让 `StaticTable` 和 T28 的源侧校验能直接读 `hdfs://`；
- HDFS 配置的来源依次是 `--source-hdfs-conf-dir`、`HADOOP_CONF_DIR`、`HADOOP_HOME/etc/hadoop`；
- 普通认证下的用户名取 `HADOOP_USER_NAME`。

**路径：** `hdfs://<authority>/<path>` 的 authority 是 nameservice 或 `host:port`。`--map-prefix` 的 SRC 必须写出 authority，例如 `hdfs://ns1/warehouse=s3://lake/warehouse`。同一张表如果混用 `hdfs://ns1/...` 和 `hdfs://nn1:8020/...`（同一集群的两种写法），每种写法都要有映射，否则按 `unmapped-path` 处理。

### D10 Kerberos（开发者 2026-12-08 确定：只用 token）

| 方案 | 成本 | 结论 |
| --- | --- | --- |
| **只用 token（选定）** | 不写任何 GSSAPI 代码，三个平台行为一致，测试环境不需要 KDC | v1.1 采用 |
| Linux 上原生 Kerberos | 加 `kerberos` cargo feature，引入 `hive_metastore_kerberos`（链接系统 GSSAPI），并打开 `hdfs-native` 的 GSSAPI；只能在 Linux 上用，发布包要多一个变体；还要多一张卡搭 KDC、开启 Kerberos 的 HDFS 和 HMS 测试环境 | 留作后续卡 |
| 完全不支持 Kerberos | 最便宜，但大多数真实集群迁不了 | 不选 |

只用 token 时，开启了 Kerberos 的集群这样迁移：

- **HDFS：** 用户在已有的集群网关上（那里本来就有 JVM 和 `kinit`）执行 `hdfs fetchdt --renewer <user> /path/token`，再设 `HADOOP_TOKEN_FILE_LOCATION=/path/token` 运行 `rdl migrate`。`hdfs-native` 用 DIGEST-MD5 SASL 认证，HA nameservice 的 token（service 为 `ha-hdfs:<ns>`）是否能被正确选中，在 T32 中验证。token 过期（默认 24 小时，最长 7 天）后需要重新获取；工具在认证失败时给出明确提示，不重试。
- **HMS：** 开启 SASL GSSAPI 的 HMS，不能用 Thrift 发现，改用 `--tables-file`（D2 的两种配方）。HMS 只开 SASL PLAIN 的，可以直接连。
- **rdl 本身不处理 keytab 和 ticket cache。** `--hms-uri` 遇到要求 GSSAPI 的 HMS 时，报错并提示改用 `--tables-file`。

## 架构

新 crate `crates/rdl-migrate`（库，用 `thiserror`），CLI 部分放在 `crates/rdl-cli/src/migrate.rs`（用 `anyhow`）。

```
            rdl migrate plan / run / validate / status
                              │
   ┌──────────── rdl-migrate ─┴───────────────────────────────────┐
   │ source::hms   (hive_metastore 0.4)   source::list (--tables-file) │
   │ store         (SourceStore: S3 = aws-sdk-s3, HDFS = hdfs-native, T32) │
   │ inventory     (iceberg-rust: 可达文件集)                        │
   │ plan          (分类、映射、冲突检查、动作列表，JSON)             │
   │ rewrite       (metadata/manifest list/manifest/pos delete，T31) │
   │ copy          (GET→PUT 到 RustFS，并发，可续跑)                  │
   │ register      (reqwest → Lakekeeper REST)                      │
   │ validate      (iceberg-rust/DataFusion 两侧对比，T28)            │
   └──────────────────────────────────────────────────────────────┘
        │ 只读                              │ 写
        ▼                                   ▼
   HMS + 源存储 (MinIO / HDFS)          RustFS + Lakekeeper
```

- **源 S3 客户端：** `aws-sdk-s3`（`rdl-common` 已依赖），path-style，endpoint 和凭据来自参数和环境变量。
- **目标：** 沿用 `rdl_common::Config`（`.env`）中的 RustFS 和 Lakekeeper 地址与凭据。
- **目标桶与 warehouse：**
  - 映射后的目标桶 `B` 是 `lake` 时，用现有的 warehouse `lake`；
  - `B` 不是 `lake` 时，在 RustFS 上建桶 `B`，并在 Lakekeeper 建 warehouse `B`，存储配置与 `rdl init` 创建的 `lake` 相同，只换桶名。复用 `rdl-init` 的幂等创建逻辑，需要给它增加一个桶名参数；
  - HDFS 源没有“源桶”这个概念，目标桶完全由映射决定。
- **namespace 映射：** HMS 库 `db` 对应 Lakekeeper namespace `db`（单层）。`--namespace-map db=ns` 可以改名。namespace 不存在时创建。

## 表的分类（计划阶段）

计划对 HMS 中的**每一张**表给出一个状态，不会遗漏：

| 状态 | 含义 | 执行时 |
| --- | --- | --- |
| `ready` | Iceberg 表，可迁移；附动作 `copy`（恒等映射）或 `rewrite`（T31 起） | 复制（或改写加复制）并注册 |
| `already-migrated` | 目标已有同 UUID 的表，`metadata-location` 等于映射后的源位置 | 跳过（只补齐缺失的对象） |
| `resync` | 目标是源的旧版本（D7） | 复制（或改写）增量，带 `overwrite` 注册 |
| `blocked` | Iceberg 表，但不能迁移；附原因码 | 跳过 |
| `skipped-non-iceberg` | 非 Iceberg 的 Hive 表，附 `table_type`、存储格式（InputFormat/SerDe）、location | 跳过 |
| `skipped-view` | Hive 视图（`VIRTUAL_VIEW`）或 Iceberg 视图 | 跳过 |
| `filtered` | 被 `--include`/`--exclude` 排除 | 跳过 |

`blocked` 原因码。不能临时编造，新增的原因码要先写进本设计：

| 原因码 | 触发条件 | 引入 |
| --- | --- | --- |
| `unsupported-property:<key>` | 含 Lakekeeper 拒绝的属性（事实 2）。注意：改写后 `write.data.path` 等仍然存在，仍会被拒 | T27 |
| `alt-scheme` | 路径为 `s3a://` 或 `s3n://`，且没有加 `--allow-alternative-schemes` | T27（T28 支持该参数） |
| `unsupported-scheme:<scheme>` | 路径不是 `s3`/`s3a`/`s3n`/`hdfs`，例如 `file://`、`abfs://`、`viewfs://` | T27 |
| `rewrite-required` | 路径需要改变才能落到目标上，也就是 HDFS 路径或 S3 换桶名、换前缀，但没有可用的映射（T31 合并前一律如此） | T27 |
| `unmapped-path` | 给了 `--map-prefix`，但表引用的某个路径不在任何 SRC 之下 | T31 |
| `multi-bucket` | 映射后的文件落在多个目标桶里（恒等映射时即源文件跨多个桶） | T27 |
| `rewrite-unsupported:<what>` | 需要改写，但遇到 D8 列出的不支持情形：`format-v3`、`format-v1`、`pos-delete-row-data` | T31 |
| `format-version` | 格式版本不在目标 warehouse 的允许范围内 | T27 |
| `encrypted` | 表使用了 Iceberg 加密 | T27 |
| `name-conflict` | 目标已有同名但不同 UUID 的表 | T27 |
| `uuid-conflict` | 目标 warehouse 中别的名字（或已删除的表）占用了同一 UUID | T27 |
| `diverged` | 目标表不是源的祖先版本（D7） | T27 |
| `target-object-conflict` | 目标上已有同 key 的对象，但大小不同（原样复制的对象），或者不是本工具为这张表写的（改写的对象）；见 D6。绝不覆盖 | T27 |
| `missing-source-object` | 可达文件在源存储上不存在 | T27 |
| `source-unreadable:<detail>` | metadata、manifest 读不了或解析失败，包括 HDFS 认证失败和加密区读不出明文 | T27 |

`target-object-conflict` 在计划阶段就能发现一部分（对目标做 HEAD）；在执行阶段发现时，该表立即停止，已复制的对象保留，表不注册，退出码为 2。

非 Iceberg 表的报告：`plan` 的终端输出末尾单独一节 “Not migrated (non-Iceberg)”，逐表列出 `db.table`、`table_type`、格式和 location，并提示可以先在 Spark 里用 Iceberg 的 `CALL <catalog>.system.migrate(...)` 或 `snapshot(...)` 转成 Iceberg 表，再运行 `rdl migrate`。JSON 计划里这些表也完整保留。它们不影响退出码，除非加了 `--fail-on-skipped`。

## CLI

```
rdl migrate plan    --hms-uri thrift://HOST:9083[,thrift://HOST2:9083] | --tables-file FILE
                    [--source-s3-endpoint URL] [--source-region us-east-1] [--source-virtual-host-style]
                    [--source-hdfs-conf-dir DIR]                                        # T32
                    [--map-prefix SRC=DST]...                                           # T31
                    [--include 'db.*'] [--exclude 'db.tmp_*'] [--namespace-map db=ns]...
                    [--out migrate-plan.json] [--json] [--fail-on-skipped]
rdl migrate run     migrate-plan.json [--dry-run] [--concurrency 8] [--verify-checksums] [--json]
rdl migrate validate migrate-plan.json [--level metadata|count|sample] [--snapshots 3]
                    [--queries FILE.sql]... [--json]                                   # T28
rdl migrate status  migrate-plan.json [--json]                                         # T28
```

- **源凭据只从环境变量读，不接受命令行参数，也不写进计划文件和日志：**
  - S3：`RDL_MIGRATE_SOURCE_ACCESS_KEY_ID`、`RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY`，以及可选的 `RDL_MIGRATE_SOURCE_SESSION_TOKEN`；
  - HDFS：`HADOOP_USER_NAME`，以及 Hadoop 标准的 `HADOOP_TOKEN_FILE_LOCATION`。
- **`plan` 完全只读**，对源和目标都不写。它就是迁移的 dry-run，输出人能读的摘要和 JSON 计划。计划内容包括：
  - 每张表的分类和动作（copy/rewrite）、源 metadata 路径和映射后的路径；
  - 快照数、对象数和字节数，其中要改写的文件数单列；
  - 要建的桶、warehouse 和 namespace；
  - 冲突。
- **`run --dry-run`** 重新读取 HMS 和目标状态，按当前状态打印将执行的动作，不做任何写入：会复制多少对象、多少字节，要改写多少文件，会建哪些桶、warehouse、namespace，会注册哪些表。
- **`run` 的执行顺序**（每张表）：
  1. 重新读 HMS，与计划比对，判断是否 `stale`；
  2. 建桶、warehouse、namespace（幂等）；
  3. 复制原样复制的文件：数据文件、equality delete 文件、统计文件；
  4. 改写并上传 position delete 文件，记录新大小（T31）；
  5. 改写并上传 manifest，记录新长度（T31；恒等映射时原样复制）；
  6. 改写并上传 manifest list；
  7. 历史 metadata（尽力）；
  8. 当前 metadata.json；
  9. 全部成功后才注册。

  这个顺序保证：任何时刻中断，目标上都不会出现“已注册但引用了缺失文件”的表。
- **大文件**：超过 64 MiB 的对象用分片上传（16 MiB 一片），否则一次 PUT。复制后用 HEAD 核对大小。
- **退出码**：`0` 表示所有 ready、resync 的表都完成；`2` 表示部分表为 blocked、stale 或 diverged，其余已完成；`1` 表示出错。
- **可测性**：仅供集成测试使用的环境变量 `RDL_MIGRATE_FAIL_AFTER_OBJECTS=N`，复制或改写 N 个对象后模拟失败退出，用来验证续跑。要在开发文档中注明“仅测试用”，`--help` 里不出现。

## 校验（T28）

| 级别 | 内容 | 通过条件 |
| --- | --- | --- |
| `metadata` | 目标 loadTable 与源 metadata 比对：table UUID、`current-snapshot-id`、快照 id 集合、每个快照的序列号和父快照、refs（branch/tag）、当前 schema id、默认分区规格 id、默认排序 id、每个快照的摘要计数（`total-records`、`total-data-files`、`total-delete-files`） | 完全相等 |
| | 恒等映射时：`metadata-location` | 逐字节相等 |
| | 改写过的表：`metadata-location`、表 `location`；当前快照可达的每个数据文件和删除文件 | 前两项等于“源值经映射”；文件集合满足“源路径经映射 = 目标路径”，一一对应，数量相等，每个文件的记录数相等。数据文件和 equality delete 文件的大小还要相等 |
| `count` | 在 `metadata` 之上：当前快照和最近 `--snapshots N` 个快照（默认 3）分别在源、目标两侧计 `count(*)`（已应用删除文件） | 两侧相等。快照摘要里的 `total-records` 只是计数校验的一项，行数判定以实际 `count(*)` 为准，因为有 position delete 时两者不等 |
| `sample`（默认） | 在 `count` 之上：按 schema 自动生成指纹查询，对每个基本类型列算 `count(col)`、`min`、`max`，对数值列算 `sum`；另外可以用 `--queries` 传入用户 SQL，两侧各跑一遍 | 用 T08 的比对器（`rdl_bench::compare`，浮点容差 1e-6）比较，全部一致 |

映射关系从计划文件读出。T28 实现校验时就按“经映射比较”来写：恒等映射是它的特例。这样 T31 和 T32 不需要改校验逻辑，只需要提供非恒等的映射。

源侧读法：用 `StaticTable::from_metadata_file`，配上源存储的 FileIO（S3 或 D9 的 HDFS 存储），注册到一个独立的 DataFusion 会话。目标侧读法：用 `rdl sql` 的 Lakekeeper catalog。结果写入 `<plan>.validation.json`，有任何不一致时退出码非 0。

## 切换流程（写进 README，T28 写 S3 部分，T32 补 HDFS 部分）

1. `rdl up`（不需要 `--seed`）。
2. 准备源访问：
   - S3 源：设置源凭据环境变量；
   - HDFS 源：准备 `core-site.xml` 和 `hdfs-site.xml`；开启 Kerberos 的集群，先在网关上 `hdfs fetchdt`，并按 D2 的配方准备 `--tables-file`。
3. `rdl migrate plan ...`：审阅非 Iceberg 表清单、blocked 原因，以及映射是否覆盖了所有路径。HDFS 源一定要给 `--map-prefix`。
4. `rdl migrate run plan.json`：源端可以照常运行，先完成大部分复制。
5. 停止源端所有写入（Spark 作业、流作业、维护任务）。
6. 重新执行 `rdl migrate plan` 和 `rdl migrate run`，只做增量复制和增量改写，表以 `resync` 前移。HDFS token 如果已过期，先重新获取。
7. `rdl migrate validate plan.json`。
8. 把读写切到 rustdatalake。源端数据保留到用户自行确认可以删除为止；工具不删除源数据。

回退：第 8 步之前，源一直未被改动，直接回到原栈即可。第 8 步之后，目标上的新提交不会回写到源。

## 任务拆分

| 卡 | 内容 | 前置 |
| --- | --- | --- |
| T27 迁移核心（S3 源） | `rdl-migrate` crate：HMS 发现（`hive_metastore` 0.4）、`--tables-file`、可达文件枚举、计划与分类（含 `rewrite-required`、`target-object-conflict`）、复制、注册、续跑与增量同步、`plan`/`run`/`run --dry-run`；e2e `it_migrate`（以 J 栈为源） | 无 |
| T28 校验与切换 | `validate`（按映射比较）、`status`、`--allow-alternative-schemes`（s3a）、README 迁移章节（S3 源）；e2e `it_migrate_validate`（TPC-H SF0.1 + Spark 交叉核对 + 故障注入） | T27 |
| T31 路径改写 | `--map-prefix`、`rewrite` 模块（metadata.json、manifest list、manifest、position delete）、改写对象的续跑标记、增量改写；e2e `it_migrate_rewrite`（J 栈 S3 源换桶名和前缀，含 MoR 表） | T27、T28 |
| T32 HDFS 源 | `hdfs-native` 源存储和 iceberg `Storage` 实现、HA 配置、token 文件、仅测试用的 HDFS compose（namenode + datanode + HMS + Spark）、README 的 HDFS 和 Kerberos 部分；e2e `it_migrate_hdfs` | T31 |

依赖链：T27 → T28 → T31 → T32。T28 和 T31 都要改 `rdl-migrate`，所以串行执行，不并行。

## 风险

- **`hive_metastore` 0.4 刚发布（2026-12-04）：** 如果连不上 HMS 3.1.3，或者在发布平台上编译不过，按 T27 的停止规则处理，不静默换方案。
- **iceberg-rust 0.11 读 Spark 写的 v2 position delete、v3 deletion vector 结果不对：** 校验会发现。按停止规则上报，并起草上游 issue，不改查询，也不跳过。
- **改写器的正确性面大**，尤其是：manifest 的序列号继承、position delete 的上下界、v1 表的 EXISTING 条目。D8 的读回检查和 T31 的 MoR e2e 是兜底手段。任何“写出的东西读回来对不上”都按停止规则处理，不放宽比较。
- **源端 metadata-log 被截断**（`write.metadata.previous-versions-max`）：会让 `resync` 退化为 `diverged`。这是保守行为，不改。
- **对象数很多的表**（大量小文件）：HEAD 和 PUT 的开销大。并发度可调；校验阶段的 `--snapshots` 也可调小。
- **HDFS 的网络可达性：**
  - 客户端要能直连每个 datanode 的数据端口；
  - datanode 只报告容器内地址或内网地址时，要设 `dfs.client.use.datanode.hostname=true`，并确保主机名可以解析；
  - 只开了 HTTP 端口的集群，`hdfs-native` 用不了，后备方案是 WebHDFS（D9），v1.1 不实现。
- **开启 Kerberos 的集群只能用 token**（D10）：token 有效期有限，大表首次复制可能超过 24 小时，需要用户续期或重新获取。e2e 测试没有 KDC，token 路径只能做单元测试，并请开发者在真实集群上手动验证。T32 报告要写明这一点。
