# T02 调研与版本冻结结论（闸门 G0）

调研日期：2026-12-05。所有结论均以当日核验的上游源码、官方文档、Release Notes、crates.io 元数据及容器镜像 manifest 为准，对应版本已冻结至 [`versions.lock`](../versions.lock)。

## G0 闸门总览

**G0 结论：通过。**

- Q1–Q10 全部有明确结论与一手证据支撑，不存在阻塞项目的硬性缺口。
- Q10 未发现与本项目同等的端到端 Rust vs JVM 湖仓基准，不触发停止规则。
- Q7 确认 Arroyo 已具备 Iceberg REST Catalog sink 且项目活跃（`v0.16.0` 于 2026-11-17 发布，近 6 个月 110 次提交），T10 无需推迟，但需绕过其源码中 `s3.path-style-access` 映射缺陷。
- 发现若干需在后续任务卡重点处理的工程细节（详见各节“对设计的影响”）：
  1. `tpchgen-arrow 4.0.0` 依赖 `arrow 59/60`，与 `iceberg 0.11.0` / `datafusion 54.2.0` 的 `arrow 58.4` 存在主版本冲突（T07 改用零依赖 `tpchgen 4.0.0` 直接构建 `arrow 58.4` `RecordBatch`）。
  2. `nimtable/iceberg-compaction` 未发布至 crates.io，且绑定 `risingwavelabs/iceberg-rust` fork 与 `nightly-2026-03-05` 工具链（T11 需隔离在独立二进制/容器镜像中构建，避免污染主 workspace）。
  3. MinIO 上游已归档 `minio/minio` 并下线 Docker Hub（404）与 Quay（401）匿名拉取，基线栈改用 Chainguard 公开构建的原生 MinIO 镜像 `cgr.dev/chainguard/minio` 并固定 digest。

| # | 问题简述 | 结论 | 影响任务 |
| --- | --- | --- | --- |
| Q1 | `iceberg` + `iceberg-catalog-rest` 对 Lakekeeper 建表/追加/读快照 | **是** | T04、T07 |
| Q2 | `iceberg-datafusion` 注册整个 namespace 查询与写入 | **部分（查询完整；写入仅 Append，DDL/缓存有限制）** | T06 |
| Q3 | Rust TPC-H 生成器、Arrow RecordBatch 与 dbgen 一致性 | **部分（`tpchgen`/`tpchgen-arrow` 与 dbgen 逐字节一致，但 Arrow 主版本错位）** | T07 |
| Q4 | RustFS 稳定版及 path-style / multipart / ListObjectsV2 / 条件写入 | **是（1.0.7 稳定版均支持，条件写入需带引号 ETag）** | T03 |
| Q5 | Lakekeeper bootstrap / warehouse `s3-compat` / 对 RustFS 凭证下发 | **是（支持 STS 下发与 remote signing，需在 T04 实测 RustFS STS）** | T04 |
| Q6 | RisingWave Iceberg REST sink / 关闭单表内置 compaction / RustFS 状态存储 | **是** | T09、T11 |
| Q7 | Arroyo Iceberg sink / REST + S3 endpoint / 默认端口 / 近 6 月活跃度 | **部分（有 REST sink、端口 5115、活跃；S3 path-style 映射有源码 bug 需显式传 `storage.*`）** | T10 |
| Q8 | `iceberg-compaction` 对接 REST catalog / 调用形式 / 并发冲突处理 | **部分（纯库、可接 REST、带乐观锁重试；但绑定 fork 与 nightly）** | T11 |
| Q9 | 基线栈 J（Spark + Iceberg + HMS standalone + MinIO）兼容组合 | **是（T13 实测确认：Spark 4.1.4 + Iceberg 1.12.0 + HMS 3.1.3；MinIO 使用 Chainguard 构建并规划转存至 GHCR）** | T13 |
| Q10 | `ostrium-labs/loams` 或其他项目是否已有同等 JVM 湖仓对比基准 | **否（不触发停止规则）** | G0 |

---

## Q1：`iceberg` 与 `iceberg-catalog-rest` 对 Lakekeeper 建表、追加写入、读快照

### 结论

**是。** `iceberg 0.11.0` 与 `iceberg-catalog-rest 0.11.0`（2026-11-03 发布）完整支持标准 Iceberg REST Catalog 协议，包括 `GET /v1/config`（含服务端通告端点解析）、创建 namespace/表（`create_table`）、通过 `DataFileWriter` 写 Parquet 并使用 `Transaction::fast_append()` 提交新快照，以及通过 `table.scan()` 读取快照数据。Lakekeeper 自身底层亦基于 `iceberg-rust`，与该协议天然兼容。

需要注意的是，自 `0.11.0` 起对象存储后端已拆分到独立 crate（如 `iceberg-storage-opendal 0.11.0`），初始化 `RestCatalogBuilder` 时需显式挂载 `OpenDalStorageFactory::S3`。

### 证据链接

- [apache/iceberg-rust v0.11.0 Release Notes](https://github.com/apache/iceberg-rust/releases/tag/v0.11.0)（包含 `parse server-advertised endpoints from GET /v1/config`、DataFusion 54 升级及 CI 使用 RustFS）
- [crates/integration_tests/tests/conflict_commit_test.rs (v0.11.0)](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/integration_tests/tests/conflict_commit_test.rs)（展示 `RestCatalogBuilder` + `OpenDalStorageFactory::S3`、`create_table`、`DataFileWriter`、`Transaction::fast_append()` 完整链路）
- [crates.io: iceberg 0.11.0](https://crates.io/crates/iceberg/0.11.0)、[crates.io: iceberg-catalog-rest 0.11.0](https://crates.io/crates/iceberg-catalog-rest/0.11.0)、[crates.io: iceberg-storage-opendal 0.11.0](https://crates.io/crates/iceberg-storage-opendal/0.11.0)

### 对设计的影响

- **T04 / T07**：除 `iceberg`、`iceberg-catalog-rest` 外，还需引入 `iceberg-storage-opendal = "0.11.0"`（启用 `opendal-s3` feature），并在构建 `RestCatalog` 时调用 `.with_storage_factory(Arc::new(OpenDalStorageFactory::S3 { customized_credential_load: None }))`。
- **版本对齐**：`iceberg 0.11.0` 依赖 `arrow-* ^58.4` 与 `parquet ^58.4`，`rdl-loader`（T07）写入的 `RecordBatch` 必须与 `arrow 58.4` 对齐。

---

## Q2：`iceberg-datafusion` 注册整个 namespace 查询与写入能力

### 结论

**部分。**

- **整库/整 namespace 注册查询：是。** `IcebergCatalogProvider::try_new(Arc<dyn Catalog>)` 会自动列举 REST catalog 中全部 namespace 并为每个 namespace 构造 `IcebergSchemaProvider` 及表级 `IcebergTableProvider`（同时暴露 `<table>$snapshots` 等元数据表）。每次 `scan()` 都会向 catalog 重新拉取最新表元数据，因此能实时看到流写入或 compaction 产生的新快照。
- **元数据缓存限制**：`IcebergCatalogProvider` 与 `IcebergSchemaProvider` 在构造时一次性快照 namespace 和表列表，源码中明确标注 `TODO: schemas/tables might become stale`；如果会话启动后外部新建了表，需重新构造 `IcebergCatalogProvider` 才能发现新表。
- **写入能力：部分。** `IcebergTableProvider::insert_into` 已实现 `INSERT INTO` 的 **Append** 写入（支持分区表与 fanout 写入，写入后由 `IcebergCommitExec` 提交事务），但不支持 `INSERT OVERWRITE`（返回 `DataFusionError::NotImplemented`）。`IcebergSchemaProvider::register_table` 仅支持注册空表（`CREATE TABLE`），不支持直接注册含数据的表；支持 `deregister_table`（`DROP TABLE`）。

### 证据链接

- [crates/integrations/datafusion/src/catalog.rs (v0.11.0)](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/integrations/datafusion/src/catalog.rs)（`IcebergCatalogProvider::try_new` 列举全部 namespace 及缓存 TODO）
- [crates/integrations/datafusion/src/schema.rs (v0.11.0)](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/integrations/datafusion/src/schema.rs)（`IcebergSchemaProvider`、`register_table`、`deregister_table`、元数据表 `$snapshots` 等）
- [crates/integrations/datafusion/src/table/mod.rs (v0.11.0)](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/integrations/datafusion/src/table/mod.rs)（`IcebergTableProvider::scan` 自动刷新与 `insert_into` 仅支持 `InsertOp::Append`）
- [crates.io: iceberg-datafusion 0.11.0](https://crates.io/crates/iceberg-datafusion/0.11.0)（依赖 `datafusion ^54`）

### 对设计的影响

- **T06（`rdl sql`）**：
  - `datafusion` 必须锁定到 **`54.2.0`**（而非 crates.io 最新主版 `56.0.0`），以与 `iceberg-datafusion 0.11.0` 的 `datafusion ^54` 严格兼容。
  - 在 `rdl sql` REPL 模式中，如用户执行建表或外部新建表，可提供刷新命令或在每次 `-e` 非交互执行时重新初始化 `IcebergCatalogProvider`。
  - `rdl sql` 可直接支持 `SELECT` 与追加型 `INSERT INTO`，满足设计文档对批查询与演示的需求。

---

## Q3：Rust TPC-H 数据生成器（`tpchgen` / `tpchgen-arrow`）与 `dbgen` 一致性

### 结论

**部分（生成器与 dbgen 逐字节一致，但 `tpchgen-arrow` 与 `iceberg 0.11.0` 的 Arrow 主版本不兼容）。**

- `datafusion-contrib/tpcgen-rs`（原 `clflushopt/tpchgen-rs`）提供纯 Rust、Apache-2.0 许可的 `tpchgen 4.0.0`（零依赖核心库）与 `tpchgen-arrow 4.0.0`（直接产出 `RecordBatch` 迭代器），多核常量内存，且 CI 将单分片与多分片输出与官方 TPC-H `dbgen` 进行**逐字节一致性校验**。
- **版本兼容性隐患**：经查 crates.io 与 `tpchgen-arrow/Cargo.toml`，`tpchgen-arrow 4.0.0` 仅支持 `arrow ^59` / `arrow ^60`，`3.0.0` 支持 `arrow ^59`，`2.0.2` 支持 `arrow ^57.1`——**没有任何发布版本支持 `arrow 58`**，而 `iceberg 0.11.0` 与 `datafusion 54.2.0` 锁定在 `arrow 58.4`。

### 证据链接

- [datafusion-contrib/tpcgen-rs README](https://github.com/datafusion-contrib/tpcgen-rs/blob/main/README.md)（说明零依赖 `tpchgen`、`tpchgen-arrow` 及与参考 `dbgen` 的逐字节测试策略）
- [datafusion-contrib/tpcgen-rs tpchgen-arrow/Cargo.toml](https://github.com/datafusion-contrib/tpcgen-rs/blob/main/tpchgen-arrow/Cargo.toml)（仅提供 `arrow_59` 与 `arrow_60` feature）
- [crates.io: tpchgen 4.0.0](https://crates.io/crates/tpchgen/4.0.0)、[crates.io: tpchgen-arrow 4.0.0](https://crates.io/crates/tpchgen-arrow/4.0.0)

### 对设计的影响

- **T07（`rdl-loader`）**：`versions.lock` 冻结零依赖的 **`tpchgen = "4.0.0"`**，不直接引入 `tpchgen-arrow`。`rdl-loader` 消费 `tpchgen` 的 8 张表类型化行迭代器，直接用工作区统一的 `arrow 58.4` builder 构造 `RecordBatch`（与 `iceberg 0.11.0` 零版本冲突、无双份 Arrow 依赖编译开销，同时 100% 保持与官方 `dbgen` 相同的行数据、日期与定点数精度）。

---

## Q4：RustFS 当前稳定版本及 S3 关键特性支持

### 结论

**是。** RustFS 当前最新稳定版本为 **`1.0.7`**（2026-11-26 发布），官方容器镜像为 `rustfs/rustfs:1.0.7`（支持 `linux/amd64` 与 `linux/arm64`）。

- **Path-style 访问**：完整支持（默认方式，端口 `9000` 为 S3 API、`9001` 为控制台）。
- **Multipart Upload**：完整支持 `CreateMultipartUpload` / `UploadPart` / `CompleteMultipartUpload` / `AbortMultipartUpload` 及分片复制，具备端到端回归测试。
- **`ListObjectsV2`**：完整支持（含分页、前缀、分隔符与元数据扩展）。
- **条件写入（`If-None-Match` / `If-Match`）**：支持 `PutObject` 与 `CompleteMultipartUpload` 的条件写前置检查及策略条件键（`s3:if-none-match` / `s3:if-match`）。需注意底层 S3 解析严格遵循 RFC 9110，客户端传入 `If-Match` / `If-None-Match` 的 ETag 值必须带双引号（如 `"etag"`），否则解析报错。
- **STS（`AssumeRole`）**：`1.0.7` 具备 STS 实现并包含 `AssumeRole` 与内联 session policy 支持（在 `1.0.7` 中专门合入了 STS 根凭据校验与内联策略 ID 修复）。
- **上游验证信号**：`apache/iceberg-rust` 在 `v0.11.0` 周期中已将自身 CI 对象存储从 MinIO 切换为 RustFS（PR #3271 / #3273）。

### 证据链接

- [rustfs/rustfs 1.0.7 Release Notes](https://github.com/rustfs/rustfs/releases/tag/1.0.7)（含 STS 与 S3 兼容性修复）
- [rustfs/rustfs E2E 测试目录 (1.0.7)](https://github.com/rustfs/rustfs/tree/1.0.7/crates/e2e_test/src)（含 `multipart_auth_test.rs`、`multipart_upload_id_test.rs`、`list_objects_v2_pagination_test.rs`、`conditional_write_policy_test.rs`、`sts_query_compat_test.rs`）
- [rustfs/rustfs conditional_write_policy_test.rs (1.0.7)](https://github.com/rustfs/rustfs/blob/1.0.7/crates/e2e_test/src/conditional_write_policy_test.rs)
- [apache/iceberg-rust PR #3271 (replace MinIO with RustFS)](https://github.com/apache/iceberg-rust/pull/3271)

### 对设计的影响

- **T03**：可放心冻结 `rustfs/rustfs:1.0.7`；环境变量使用 `RUSTFS_ACCESS_KEY`、`RUSTFS_SECRET_KEY`、`RUSTFS_VOLUMES=/data`、`RUSTFS_ADDRESS=0.0.0.0:9000`、`RUSTFS_CONSOLE_ADDRESS=0.0.0.0:9001`（或 `RUSTFS_CONSOLE_ENABLE` 控制）。
- 全栈保持 S3 path-style 访问；如后续使用条件写入，确保 SDK 发送合规的带引号 ETag（`aws-sdk-s3` / `opendal` 默认合规）。

---

## Q5：Lakekeeper 稳定版 API、`s3-compat` 完整配置及对 RustFS 凭证下发

### 结论

**是。** Lakekeeper 当前最新稳定版为 **`v0.15.1`**（2026-11-15 发布，镜像 `quay.io/lakekeeper/catalog:v0.15.1`，支持 `linux/amd64` 与 `linux/arm64`）。

1. **Bootstrap API**：`POST /management/v1/bootstrap`
   - 最小请求体：`{"accept-terms-of-use": true}`。无鉴权 / `LAKEKEEPER__AUTHZ_BACKEND=allowall` 时无需 `Authorization` 头。T04 用锁定的 v0.15.1 镜像实测首次返回 HTTP 204，重复调用返回 HTTP 400，且 `error.type` 为 `CatalogAlreadyBootstrapped`。T04 也按任务卡兼容 HTTP 409。
   - `LAKEKEEPER__ENABLE_DEFAULT_PROJECT` 默认为 `true`，会自动创建 NIL Project ID（`00000000-0000-0000-0000-000000000000`），使客户端可按裸 warehouse 名称连接。
   - **前置步骤**：启动 `serve` 前须运行一次 `lakekeeper migrate`（需要 Postgres 扩展 `uuid-ossp`、`pgcrypto`、`pg_trgm`、`btree_gin`、`btree_gist`，若连接角色具备 `CREATE` 权限会自动安装）。
2. **Warehouse API**：`POST /management/v1/warehouse`（`s3-compat` flavor 完整配置）
   ```json
   {
     "warehouse-name": "lake",
     "storage-profile": {
       "type": "s3",
       "flavor": "s3-compat",
       "bucket": "lake",
       "region": "us-east-1",
       "endpoint": "http://rustfs:9000",
       "path-style-access": true,
       "sts-enabled": true,
       "remote-signing-enabled": true
     },
     "storage-credential": {
       "type": "s3",
       "credential-type": "access-key",
       "aws-access-key-id": "<RUSTFS_ACCESS_KEY>",
       "aws-secret-access-key": "<RUSTFS_SECRET_KEY>"
     },
     "delete-profile": { "type": "hard" }
   }
   ```
   - 必填字段：`bucket`、`region`、`sts-enabled`。
   - `s3-compat` 下 `sts-role-arn` 可省略（无角色直接调用 STS），`sts-endpoint` 默认复用 `endpoint`，`remote-signing-enabled` 默认 `true`，`sts-token-validity-seconds` 默认 `3600`。
3. **对 RustFS 凭证下发（STS / Remote Signing）**：
   - Lakekeeper 支持三种数据面访问模式，由客户端 `X-Iceberg-Access-Delegation` 头选择：`vended-credentials`（STS 临时凭证）、`remote-signing`（SigV4 远程签名）、`client-managed`（客户端自持凭据）。
   - RustFS `1.0.7` 实现了 AWS STS `AssumeRole` 与内联 session policy（见 Q4），理论上可支持 `sts-enabled: true`；但 Lakekeeper 官方文档目前明确声明 STS 实测对象为 AWS、Silo 与 SeaweedFS，尚未将 RustFS 列入官方实测矩阵，且部分客户端（如 Q7 中的 Arroyo）未映射 `s3.session-token`。
   - **稳妥策略**：T04 建 warehouse 时实测 `sts-enabled: true` 对 RustFS 的存储校验（创建 warehouse 时 Lakekeeper 会自动验证 STS/S3 连通性）；若 RustFS STS 与 Lakekeeper 存在策略字段差异，则降级为 `sts-enabled: false` + `remote-signing-enabled: true`，并允许客户端（如 DataFusion / RisingWave / Arroyo）按需使用 remote signing 或 `client-managed` 静态凭据。

### 证据链接

- [lakekeeper/lakekeeper v0.15.1 Release Notes](https://github.com/lakekeeper/lakekeeper/releases/tag/v0.15.1)
- [Lakekeeper Bootstrap 文档 (v0.15.1)](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/docs/docs/bootstrap.md)
- [Lakekeeper Storage 总览：Vended Credentials / Remote Signing (v0.15.1)](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/docs/docs/storage.md)
- [Lakekeeper S3 Storage Profile 完整参数与 `s3-compat` 示例 (v0.15.1)](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/docs/docs/storage-s3.md)
- [Lakekeeper Configuration 参考 (v0.15.1)](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/docs/docs/configuration.md)

### 对设计的影响

- **T03**：`deploy/compose.yaml` 中须包含 `lakekeeper-migrate` 一次性服务（`command: ["migrate"]`），主服务 `lakekeeper` 通过 `depends_on: { lakekeeper-migrate: { condition: service_completed_successfully } }` 启动，并配置 `LAKEKEEPER__PG_DATABASE_URL_READ`、`LAKEKEEPER__PG_DATABASE_URL_WRITE`、`LAKEKEEPER__PG_ENCRYPTION_KEY`、`LAKEKEEPER__AUTHZ_BACKEND=allowall`。
- **T04**：锁定的 RustFS 1.0.7 与 Lakekeeper v0.15.1 实测支持 STS。以 `sts-enabled: true` 创建 warehouse 返回 HTTP 201，创建表时发送 `X-Iceberg-Access-Delegation: vended-credentials` 可得到含 `s3.session-token` 的临时凭据。无需改用 remote signing，保留 `remote-signing-enabled: true` 供支持该模式的客户端显式选择。
- **T04 的 REST 响应**：`GET /management/v1/warehouse` 列出 `warehouses`，其中通过 `name` 读取已有项的 `warehouse-id`，再用 `GET /management/v1/warehouse/{id}` 获取 `storage-profile`、`delete-profile` 和 `storage-credential-type`，不返回密钥。用该 ID 请求 `POST /catalog/v1/{id}/namespaces`，首建返回 HTTP 200，同名冲突返回 HTTP 409（`AlreadyExistsException`）。
- **并发提示**：`querygraph/catalog-bench` 曾报告 Lakekeeper 0.13.3 在 8 并发写同一表时出现 Postgres deadlock（HTTP 503）；本项目的流引擎按设计各写独立表（`demo.orders_rw`、`demo.orders_arroyo`），且已采用最新 `v0.15.1`。

---

## Q6：RisingWave 稳定版 Iceberg REST sink、内置 compaction 开关与 RustFS 状态存储

### 结论

**是。** RisingWave 当前最新稳定版为 **`v3.1.2`**（2026-11-23 发布，镜像 `risingwavelabs/risingwave:v3.1.2`，支持 `linux/amd64` 与 `linux/arm64`）。

1. **Iceberg Sink 接 REST Catalog 所需参数**（见 `IcebergCommon` 与 `IcebergConfig` 源码）：
   - Catalog 参数：`catalog.type = 'rest'`、`catalog.uri = 'http://lakekeeper:8181/catalog'`、`warehouse.path = 'lake'`（对应 Lakekeeper warehouse 名）、`database.name = 'demo'`、`table.name = 'orders_rw'`。
   - S3 参数：`s3.endpoint = 'http://rustfs:9000'`、`s3.region = 'us-east-1'`、`s3.access.key = '...'`、`s3.secret.key = '...'`、`s3.path.style.access = 'true'`（若使用 Lakekeeper vended credentials 也可配置 `vended_credentials = 'true'`）。
   - 写入模式：`type = 'append-only'`（或 `upsert`）、`create_table_if_not_exists = 'true'`。
2. **关闭单张表的内置 Iceberg compaction**：**支持，且默认即为关闭。** 在 `IcebergConfig` 中 `enable_compaction` 默认为 `false`（`#[serde(rename = "enable_compaction", default)]`），建 sink 时显式写 `enable_compaction = 'false'`（并且可通过 `ALTER SINK` 动态调整），即可确保单表不会触发 RisingWave 内置 Iceberg compaction，避免与外部 `iceberg-compaction` 并发冲突。
3. **状态存储使用 RustFS（`hummock+s3` 自定义 endpoint）**：**支持。** 通过环境变量即可将 Hummock 状态存储指向 RustFS 桶 `stream-state`：
   - `RW_STATE_STORE=hummock+s3://stream-state`
   - `RW_DATA_DIRECTORY=hummock`
   - `RW_S3_ENDPOINT=http://rustfs:9000`
   - `RW_IS_FORCE_PATH_STYLE=true`
   - `RW_DO_NOT_CONFIG_BUCKET_LIFECYCLE=true`
   - `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、`AWS_REGION=us-east-1`
   - 该组合（RisingWave v3.1 + RustFS + Lakekeeper + Postgres）已在 `ostrium-labs/loams` 的 `bench/stream/compose.yaml` 实盘验证。

### 证据链接

- [risingwavelabs/risingwave v3.1.2 Release Notes](https://github.com/risingwavelabs/risingwave/releases/tag/v3.1.2)
- [src/connector/src/connector_common/iceberg/mod.rs (v3.1.2)](https://github.com/risingwavelabs/risingwave/blob/v3.1.2/src/connector/src/connector_common/iceberg/mod.rs)（`IcebergCommon` 全部 REST 与 S3 参数定义）
- [src/connector/src/sink/iceberg/config.rs (v3.1.2)](https://github.com/risingwavelabs/risingwave/blob/v3.1.2/src/connector/src/sink/iceberg/config.rs)（`enable_compaction` 默认 `false` 及 `compaction_interval_sec` 配置）
- [ostrium-labs/loams bench/stream/compose.yaml](https://github.com/ostrium-labs/loams/blob/main/bench/stream/compose.yaml)（RisingWave 3.1.x 使用 `hummock+s3` 连接 RustFS 的完整 compose 示例）

### 对设计的影响

- **T09**：在 `deploy/compose.risingwave.yaml` 中可用单容器 `standalone` 模式（或最小角色组合）连接常驻 Postgres（独立库）与 RustFS `stream-state` 桶，务必设置 `RW_IS_FORCE_PATH_STYLE=true` 与 `RW_DO_NOT_CONFIG_BUCKET_LIFECYCLE=true`。
- **T09 / T11**：创建 `demo.orders_rw` sink 时显式指定 `enable_compaction = 'false'`，严格落实设计取舍，防止与 `iceberg-compaction` 争抢提交。

---

## Q7：Arroyo Iceberg sink、REST Catalog、S3 兼容 endpoint、端口与活跃度

### 结论

**部分（功能具备、活跃度高、可纳入 T10；但 S3 兼容路径样式与 STS token 映射存在源码缺陷，需通过显式 `storage.*` 参数规避）。**

1. **Iceberg Sink 与 REST Catalog**：**支持。** Arroyo `v0.16.0` 内置原生 `iceberg` sink 连接器（`crates/arroyo-connectors/src/filesystem/iceberg.rs`），基于 `iceberg-catalog-rest` 实现，仅支持 `catalog.type = 'rest'`（参数：`catalog.rest.url`、`catalog.warehouse`、`catalog.rest.token`、`namespace`、`table_name`），输出格式必须为 Parquet，提交采用幂等 `arroyo.commit-id` + `fast_append()`。
2. **S3 兼容 Endpoint**：**支持，但有两处源码缺陷需规避**（详见 `crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs`）：
   - 缺陷 A：在 `get_storage_provider()` 中，代码将 catalog 返回的 `config` 映射为 `our_config` 后，错误地执行了 `our_config.remove("s3.path-style-access")`（而非 `config.remove(...)`），导致从 REST catalog 下发的 `s3.path-style-access` 永远不会被转换成 `virtual_hosted_style_request`。
   - 缺陷 B：`CONFIG_MAPPINGS` 仅映射了 `s3.region`、`s3.endpoint`、`s3.access-key-id`、`s3.secret-access-key` 四项，**未映射 `s3.session-token`**，若 Lakekeeper 下发 STS 临时凭证会缺少 session token。
   - **规避方式**：`get_storage_provider()` 会将用户在 SQL `WITH (...)` 中传入的 `storage.*` 选项直接覆盖写入 `our_config` 并传给 `StorageProvider::for_url_with_options`。因此在 DDL 中显式传入 `'storage.aws_endpoint' = 'http://rustfs:9000'`、`'storage.virtual_hosted_style_request' = 'false'`、`'storage.aws_allow_http' = 'true'`、`'storage.aws_region' = 'us-east-1'`、`'storage.aws_access_key_id'`、`'storage.aws_secret_access_key'` 即可绕过两处缺陷。
3. **默认端口**（确认自 `crates/arroyo-rpc/default.toml`）：
   - **API / Web UI HTTP 端口：`5115`**（`[api] http-port = 5115`）
   - 其他内部端口：Admin HTTP `5114`、Controller RPC `5116`、Compiler RPC `5117`、Node RPC `5118`。
4. **近 6 个月提交与发版活跃度**：**活跃。** 2026-06-05 至 2026-12-05 共 **110 次提交**（最近一次提交 2026-11-25），并于 **2026-11-17** 发布了重大版本 **`v0.16.0`**（合并 140+ PR，Cloudflare Basin Pipelines 托管服务 GA，且已启动 0.17 / 1.0 开发）。

### 证据链接

- [ArroyoSystems/arroyo v0.16.0 Release Notes](https://github.com/ArroyoSystems/arroyo/releases/tag/v0.16.0)
- [crates/arroyo-connectors/src/filesystem/iceberg.rs (v0.16.0)](https://github.com/ArroyoSystems/arroyo/blob/v0.16.0/crates/arroyo-connectors/src/filesystem/iceberg.rs)
- [crates/arroyo-connectors/src/filesystem/config.rs (v0.16.0)](https://github.com/ArroyoSystems/arroyo/blob/v0.16.0/crates/arroyo-connectors/src/filesystem/config.rs)（`IcebergRestCatalog` 与 `IcebergSink` 选项定义）
- [crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs (v0.16.0)](https://github.com/ArroyoSystems/arroyo/blob/v0.16.0/crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs)（`CONFIG_MAPPINGS`、`get_storage_provider()` bug 及 `storage_options` 覆盖逻辑）
- [crates/arroyo-rpc/default.toml (v0.16.0)](https://github.com/ArroyoSystems/arroyo/blob/v0.16.0/crates/arroyo-rpc/default.toml)（默认端口 `5115`）

### 对设计的影响

- **DESIGN.md 端口表**：确认 Arroyo 服务端口为 **`5115`**（`deploy/compose.arroyo.yaml` 暴露并做健康检查）。
- **T10（正常推进，不推迟至 v1.1）**：通过 Arroyo REST API (`:5115/api/v1/...`) 提交写入 `demo.orders_arroyo` 的 SQL 时，必须在 `WITH` 子句中显式传入 `storage.aws_endpoint`、`storage.virtual_hosted_style_request = 'false'`、`storage.aws_allow_http = 'true'` 及 RustFS 静态凭据，规避上述两处上游源码缺陷。注意其 REST 配置键名为 `catalog.rest.url`（非 `catalog.uri`）与 `catalog.warehouse`。

---

## Q8：`iceberg-compaction` 对接 REST Catalog、调用形式与并发冲突处理

### 结论

**部分（纯 Rust、支持 REST Catalog、具备乐观锁重试机制；但未发版到 crates.io，且依赖 `risingwavelabs/iceberg-rust` fork 与 Rust nightly 工具链）。**

1. **能否对接 REST Catalog**：**能。** `nimtable/iceberg-compaction` 核心库 `iceberg-compaction-core` 接收任意 `Arc<dyn iceberg::Catalog>`，仓库内直接提供 `examples/rest-catalog/src/main.rs` 演示对接 Iceberg REST Catalog + S3。支持 `Full`、`SmallFiles`、`FilesWithDelete`、`Auto` 四种规划策略、bin-pack 文件分组、Iceberg v2/v3 删除文件应用以及基于 DataFusion 的可控内存执行与落盘 spill。
2. **调用形式**：**纯 Rust 库（Library），非官方独立 CLI / 容器服务。** 仓库本身不包含持久化调度器或官方 Docker 镜像，也不执行快照过期（snapshot expiration）或孤儿文件清理（需由宿主服务/CLI 另行调用）。此外，该 crate 尚未发布到 crates.io，仅能通过 git 引用。
3. **工具链与依赖隔离风险**：
   - `nimtable/iceberg-compaction` 在 `Cargo.toml` 中锁定的是 **`risingwavelabs/iceberg-rust` fork**（`rev = 6e974ce0...`），而非 crates.io 的 `apache/iceberg-rust 0.11.0`。
   - 其 `rust-toolchain.toml` 锁定为 **`nightly-2026-03-05`**，而本项目主 workspace（T01）锁定为稳定版 **Rust `1.100.1`**。
4. **并发写入冲突处理**：
   - `CommitManager::rewrite_files_with_delete_cleanup_sequence` 使用 Iceberg `Transaction::rewrite_files()`，携带 `starting_snapshot_id`、`set_new_data_file_sequence_number(snapshot.sequence_number())`、`set_check_file_existence(true)` 和 `set_inherit_parent_snapshot_properties(true)`。
   - 遇到并发写入导致的乐观锁冲突或瞬时提交失败时，通过 `backon::ExponentialBuilder` 进行指数退避重试（默认 `max_retries = 3`，`retry_initial_delay = 1s`，`retry_max_delay = 10s`），每次重试都会重新 `catalog.load_table()` 加载最新表元数据并校验 `schema_id` 一致性，使并发追加写入（`fast_append`）与 compaction（`rewrite_files`）能够在不丢失新快照的前提下 rebase 提交；若并发变更修改了 schema 或移除了待重写文件，则安全失败而非覆盖数据。

### 证据链接

- [nimtable/iceberg-compaction README](https://github.com/nimtable/iceberg-compaction/blob/main/README.md)（能力边界、纯库定位与 REST 示例）
- [nimtable/iceberg-compaction Cargo.toml](https://github.com/nimtable/iceberg-compaction/blob/main/Cargo.toml)（锁定 `risingwavelabs/iceberg-rust` fork 与 `datafusion = "54.1"`）
- [nimtable/iceberg-compaction rust-toolchain.toml](https://github.com/nimtable/iceberg-compaction/blob/main/rust-toolchain.toml)（锁定 `nightly-2026-03-05`）
- [nimtable/iceberg-compaction core/src/compaction/mod.rs](https://github.com/nimtable/iceberg-compaction/blob/main/core/src/compaction/mod.rs)（`CommitManager`、`CommitManagerRetryConfig`、`rewrite_files_with_delete_cleanup_sequence` 并发重试与一致性校验逻辑）

### 对设计的影响

- **T11（关键架构建议）**：
  - 由于 `iceberg-compaction-core` 依赖 `risingwavelabs/iceberg-rust` fork 且要求 nightly Rust，**不要将其直接加入主 Cargo workspace 的 `[workspace.dependencies]`**，否则会破坏主项目 Rust `1.100.1` 稳定版编译或引入两套不兼容的 `iceberg` crate。
  - 推荐在 T11 中为 `compaction` profile 编写一个**独立的轻量 Rust 包装二进制/Dockerfile**（固定引用 `versions.lock` 中的 `nimtable/iceberg-compaction` commit `65998fee970e1f4745c32655f39818bae9b8ceb5`），提供常驻定时调度（默认每 10 分钟合并 `demo.orders_*`）以及一次性执行模式供 `rdl compact <table>` 调用（或通过 `docker compose run --rm` / 独立二进制执行）。这样既严格遵守“全部使用 Rust、独立接入 `iceberg-compaction`、不依赖流引擎”的设计目标，又保持主 workspace 100% 稳定版工具链。

---

## Q9：基线栈 J（Spark + Iceberg + Hive Metastore Standalone + MinIO）推荐兼容组合

### 结论

**是（T13 决策并实测验证：Spark 4.1.4 + Iceberg 1.12.0 + Hive Metastore 3.1.3 + Chainguard MinIO）。**

1. **Spark 4.1 + Iceberg 1.12 Runtime（T13 升级决策与实测验证）**：
   - Apache Iceberg 最新稳定版为 **`1.12.0`**（2026-09-30 发布）。官方文档 `Multi-Engine Support` 将 Spark `3.5`、`4.0`、`4.1` 均列为 **Maintained**。
   - **改用 Spark 4.1 的决定与理由**：T02 调研阶段曾暂定 Spark 3.5.10，但在进入 T13 实施前决定改为 **Apache Spark `4.1.4`（Scala 2.13，Java 21）**，原因如下：
     1. 选用 Iceberg 1.12 官方维护矩阵中最新的 Spark 4.1 分支，避免基准测试遭受“拿旧版本 Spark 当靶子”的质疑；
     2. Spark 4.1 官方默认镜像已全面转向 Scala 2.13 与 Java 21 LTS，具备最新 Catalyst/AQE 与向量化执行改进，能代表当下最强的开源 JVM 湖仓基线。
   - 核验并冻结镜像与 Maven Central 坐标：
     - 官方多架构镜像（`linux/amd64` + `linux/arm64`）：`apache/spark:4.1.4-scala2.13-java21-ubuntu@sha256:d7a09d9408dbae2a85f312d0768eacfe9f66727f56102c031f843e881bc44be5`
     - `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`（HTTP 200 核验存在，SHA-256 已校验）
     - `org.apache.iceberg:iceberg-aws-bundle:1.12.0`（用于 `org.apache.iceberg.aws.s3.S3FileIO` 直连 MinIO，避免 Spark 侧 Hadoop S3A 依赖冲突）。
2. **Hive Metastore 兼容性实测发现（HMS 4.2.1 → HMS 3.1.3）**：
   - T02 原拟采用 `apache/hive:standalone-metastore-4.2.1`，但 T13 在 `rdl-dev` 实测发现：Spark 4.1.4 内置的 Hive 客户端仍为 `hive-metastore-2.3.10.jar`，Iceberg 1.12 `HiveCatalog` 在调用 `tableExists` / `register_table` 时会发起 Thrift RPC `get_table`；而 **Apache Hive 4.0+（HIVE-26537，包含 4.0.1 与 `standalone-metastore-4.2.1`）已移除旧版 `get_table` 接口**，导致服务端返回 `org.apache.thrift.TApplicationException: Invalid method name: 'get_table'`（上游追踪见 Iceberg Issue #12878）。
   - 按 T13 停止规则保持 Spark 4.1 不变，改用官方 **`apache/hive:3.1.3@sha256:d102ba29ad07e93c303894896203a80b903c0001d80221f1cb9fea92dcac06e4`**（`SERVICE_NAME=metastore`，仅运行独立 Metastore 服务，不启动 HiveServer2；注意该官方镜像为 `linux/amd64`，与 `rdl-dev`、CI 及 AWS `m7i.2xlarge` 一致）。
   - 在 `bench/stacks/j/Dockerfile.hms` 中将镜像自带的旧版 `postgresql-9.4.1208.jre7.jar` 替换为经 SHA-256 校验的 `org.postgresql:postgresql:42.7.15`（以支持 PostgreSQL 16 默认的 `scram-sha-256` 认证），并链接镜像内置的 `hadoop-aws-3.1.0.jar` 与 `aws-java-sdk-bundle-1.11.271.jar` 到 `/opt/hive/lib/`，使 HMS 可正常注册 `s3://lake/...` 路径下的 Iceberg 表。实测 Spark 4.1.4 + Iceberg 1.12.0 + HMS 3.1.3 互操作完全正常，且无需关闭 `hive.metastore.client.capability.check`。
3. **MinIO 镜像变更与转存计划**：
   - 上游 `minio/minio` GitHub 仓库已于 2026 年归档（最后 Release 为 `RELEASE.2025-10-15T17-29-55Z`），Docker Hub `minio/minio` 返回 `404`，`quay.io/minio/minio` 返回 `401 Unauthorized`，均无法匿名拉取。
   - 为严格遵循“基线栈 J/M 仍使用 MinIO 而不擅自替换组件”的原则，T02 冻结了 Chainguard 公开构建的上游 MinIO 镜像 **`cgr.dev/chainguard/minio@sha256:33c0bd05...`**（内含原生 `minio version RELEASE.2026-11-23T00-10-37Z`，AGPLv3 开源构建，自带 `mc` 与 `bash`）。T13 已使用该镜像调通 Stack J 与 Stack M，并在 `bench/stacks/README.md` 提供转存至 `ghcr.io/zkidp/minio:RELEASE.2026-11-23T00-10-37Z` 的命令，由开发者本人执行推送后更新 `versions.lock` 以保障长期复现。

### 证据链接

- [Apache Iceberg Multi-Engine Support 官方文档](https://github.com/apache/iceberg/blob/main/site/docs/multi-engine-support.md)
- [apache/iceberg 1.12.0 Release](https://github.com/apache/iceberg/releases/tag/apache-iceberg-1.12.0)
- [Maven Central: iceberg-spark-runtime-4.1_2.13 1.12.0](https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar)（HTTP 200 实测存在）
- [Maven Central: iceberg-aws-bundle 1.12.0](https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar)（HTTP 200 实测存在）
- [Maven Central: postgresql 42.7.15](https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar)（HTTP 200 实测存在）
- [Apache Iceberg Issue #12878（Hive 4 HMS 移除 Thrift `get_table` 导致 Spark HiveCatalog 报错）](https://github.com/apache/iceberg/issues/12878)
- [Apache Hive Docker 官方文档](https://github.com/apache/hive/blob/master/packaging/src/docker/README.md) 与 [Docker Hub: apache/hive tags](https://hub.docker.com/r/apache/hive/tags)
- [minio/minio GitHub 仓库（已归档）](https://github.com/minio/minio)

### 对设计的影响

- **T13（基线栈 J / M）**：
  - Stack J 使用 `cgr.dev/chainguard/minio`（待开发者转存至 GHCR）+ `postgres:16` + `apache/hive:3.1.3`（metastore 模式，注入 `postgresql-42.7.15.jar` 与内置 S3A）+ `apache/spark:4.1.4-scala2.13-java21-ubuntu`（预置 `iceberg-spark-runtime-4.1_2.13:1.12.0` 与 `iceberg-aws-bundle:1.12.0`）。
  - Stack M（消融）使用同一份 MinIO 镜像 + `postgres:16` + `lakekeeper` + `rdl-sql (DataFusion)`，保证 Stack R vs M（RustFS vs MinIO）与 Stack M vs J（Lakekeeper+DataFusion vs HMS+Spark）的消融对比公平可复现。
  - Stack J 的 `bench/stacks/j/conf/` 同时提供 `default.conf`（纯官方默认参数）与 `tuned.conf`（公开写明内存、shuffle 分区数、AQE 等调优项），满足 `DESIGN.md` 基准方法要求。

---

## Q10：`ostrium-labs/loams` 及公开生态是否存在同等 JVM 对比基准

### 结论

**否（不触发停止规则，G0 通过）。**

1. **`ostrium-labs/loams` 的 `bench/` 目录排查**：
   - 检查了 `ostrium-labs/loams` `main` 分支 `bench/` 下全部 19 个子目录：`all`、`cloud`、`confluent`、`cost`、`durable`、`gateway`、`git`、`git-wal`、`graph`、`house`、`iggy`、`kv`、`meter`、`pg`、`results`、`sql`、`stream`、`transfer`、`transport`，以及 `docs/benchmarks/` 下全部基准报告。
   - 该仓库测试的是 Loams 自研多引擎平台向 1B QPS 演进的吞吐与成本：`bench/sql` 测 TiDB/TiKV OLTP 点查；`bench/house` 测 ClickHouse/自研 OLAP 引擎点查聚合；`bench/stream` 测 RisingWave vs Flink 的 Kafka/Iggy 流吞吐；`bench/all` 测 11 个引擎并发跑在同一台笔记本上的总 QPS。**不存在** RustFS + Lakekeeper + DataFusion 对标 MinIO + Hive Metastore + Spark SQL 的 Iceberg 湖仓 TPC-H 基准。
2. **其他公开项目排查**：
   - 最接近的公开仓库是 **`querygraph/catalog-bench`**（Rust 编写的 Iceberg REST Catalog 与数据路径基准），但其对比维度与本项目明显不同：
     - 主套件 `commit` 仅测各 Iceberg REST Catalog（LakeCat / Polaris / Gravitino / Nessie / Lakekeeper）在同一 MinIO 上的 `set-properties` 元数据提交吞吐，不涉及 SQL 查询或存储消融。
     - 子项 `rust-vs-jvm` 仅在同一 MinIO 上用 **1 条合成的过滤聚合查询**对比 Sail/DataFusion 与 Spark 3.5.3 扫描 **原始 Parquet 目录**（16 个文件、87 MB、320 万行），**未走 Iceberg 表格式、未跑 TPC-H 22 条查询、无 Hive Metastore 对照、无 RustFS vs MinIO 消融**，且其 `RESULTS.md` 明确声明 *"Cold start, resident memory, and GC behavior are outside this benchmark."*。
   - 其余常见基准（如 DataFusion/Comet/Sail 对 Spark 的单引擎 TPC-H 对比、RustFS 对 MinIO 的纯对象存储 warp 基准）均只测单一组件，未提供可一键复现的三栈对照（Stack R 全 Rust / Stack J JVM 基线 / Stack M 消融）与 cgroup 空闲内存、峰值内存、冷启动、CPU 秒、镜像体积及 TPC-H 22 条全量正确性比对。

### 证据链接

- [ostrium-labs/loams bench/ 目录](https://github.com/ostrium-labs/loams/tree/main/bench)
- [ostrium-labs/loams bench/all/README.md](https://github.com/ostrium-labs/loams/blob/main/bench/all/README.md)（1B-QPS 综合基准说明）
- [ostrium-labs/loams bench/sql/README.md](https://github.com/ostrium-labs/loams/blob/main/bench/sql/README.md)（TiDB/TiKV OLTP 基准）
- [ostrium-labs/loams bench/stream/compose.yaml](https://github.com/ostrium-labs/loams/blob/main/bench/stream/compose.yaml)（RisingWave vs Flink 流基准）
- [querygraph/catalog-bench README](https://github.com/querygraph/catalog-bench/blob/master/README.md) 与 [RESULTS.md](https://github.com/querygraph/catalog-bench/blob/master/RESULTS.md)（最接近的公开项目，仅含单查询裸 Parquet `rust-vs-jvm` 且排除冷启动与常驻内存）

### 对设计的影响

- **G0 闸门通过**：项目定位依然具备独特价值——面向 16 GB 单机与可复现云基准的零 JVM 端到端 Iceberg 湖仓脚手架及三栈消融实测，可按 `docs/PLAN.md` 正常进入 M1（T03）开发。

---

# v1.1 迁移工具调研（T27/T28/T31/T32 设计依据）

调研日期：2026-12-08。目的是核实 `docs/MIGRATION.md` 的方案与实际 API 相符。版本沿用 `versions.lock`：Lakekeeper `v0.15.1`、`iceberg` / `iceberg-catalog-rest` `0.11.0`、HMS `3.1.3`、Iceberg Java `1.12.0`。源码链接固定到 tag 或 commit。M8–M12 是开发者决定 v1.1 支持 HDFS 源和路径改写后补充的。

| # | 问题 | 结论 |
| --- | --- | --- |
| M1 | Lakekeeper 的 register 接口做哪些检查 | 要求 metadata 文件和表 location 都在 warehouse 基础位置之下；用 warehouse 的存储配置读 metadata；拒绝数据路径属性和大部分 `write.metadata.*`；检查格式版本和 UUID 占用；支持 `overwrite` |
| M2 | Lakekeeper 是否接受 `s3a://` 路径 | 默认不接受；warehouse 存储配置设 `allow-alternative-protocols: true` 后接受 |
| M3 | iceberg-rust 能否带 `overwrite` 注册 | 否：`RestCatalog::register_table` 写死 `overwrite: Some(false)`（`v0.11.0` 与 `main` 相同），需要直接调用 REST |
| M4 | iceberg-rust 能否枚举一张表引用的全部文件 | 是，公开 API 足够，上游 purge 逻辑可作模板 |
| M5 | iceberg-rust 能否不经 catalog 打开源表 | 是：`StaticTable::from_metadata_file`；OpenDAL S3 接受 `s3`/`s3a`/`s3n` |
| M6 | 如何从 HMS 发现 Iceberg 表 | 表参数 `table_type=ICEBERG`、`metadata_location`；`iceberg-catalog-hms 0.11` 基于 `hive_metastore` crate（volo-thrift），其 `list_tables` 不过滤非 Iceberg 表；iceberg-rust 用 `apache/hive:3.1.3` 测试 |
| M7 | Iceberg 路径是否含 endpoint | 否。路径为 `scheme://bucket/key`，endpoint 属于 FileIO 配置，所以按同桶名同 key 复制无需改写元数据 |
| M8 | Iceberg Java `RewriteTablePath` 改写什么、保留什么 | 前缀替换；改 metadata.json 的路径和 4 个路径属性、manifest list 的路径和长度、manifest 条目路径（按原状态和序列号写回）、position delete 的 `file_path` 列；统计文件原样复制；DV 改 `referenced-data-file`；快照、序列号、schema、规格、refs 不变 |
| M9 | iceberg-rust 0.11 能否写出“保持原条目”的 manifest 和 manifest list | 能：`ManifestWriter::add_file`/`add_existing_file`/`add_delete_file`、`ManifestListWriter` 都公开，带序列号的 manifest 不会被重新分配。例外：EXISTING/DELETED 条目必须带文件序列号（v1 表没有）；v3 会分配 `first_row_id` |
| M10 | iceberg-rust 0.11 的 FileIO 能否读 `hdfs://` | 不能直接读：`iceberg-storage-opendal 0.11` 没有 HDFS；但 `iceberg::io::Storage`/`StorageFactory` 可插拔，可以自己实现 |
| M11 | 不用 JVM 的 HDFS 客户端：编译平台、HA、Kerberos | `hdfs-native`：纯 Rust，CI 覆盖三平台，支持 HA/observer/ViewFS/RBF、GSSAPI（运行时加载）、delegation token 和 `HADOOP_TOKEN_FILE_LOCATION`。OpenDAL webhdfs：单 endpoint、无 SPNEGO、只有 `user.name` 和 delegation token |
| M12 | HMS 客户端能否用 SASL/Kerberos | `hive_metastore` 0.4.0：纯 Rust，三平台 Tier 1，测过 HMS 2.3.7/3.1.3/4.0.0，支持多 URI HA、SASL PLAIN；Kerberos 在 `hive_metastore_kerberos` 中，只支持 Linux |

## M1：Lakekeeper `registerTable`（v0.15.1）

处理函数 [`crates/lakekeeper/src/server/tables.rs` L316–L640](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L316-L640)，关键行：

- [L410](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L410)：`storage_profile.require_allowed_location(&metadata_location)`；
- [L416](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L416)：`read_metadata_file(&file_io, ...)`，`file_io` 来自 warehouse 的存储配置，所以要先把文件复制到目标存储再注册；
- [L447–L448](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L447-L448)：`validate_table_properties` 与表 location 检查。属性规则见 [L2445–L2490](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L2445-L2490)：拒绝 `write.data.path`、`write.object-storage.path`、`write.folder-storage.path`，以及白名单（`previous-versions-max`、`delete-after-commit.enabled`、`compression-codec`、`metrics.*`）之外的 `write.metadata.*`；
- [L453](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L453)：`ensure_format_version_allowed`；
- [L467](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L467)、[L1106–L1140](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L1106-L1140)：UUID 被另一张表（含已删除的表）占用时返回 409；
- [L475](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L475)、[L1152–L1185](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/server/tables.rs#L1152-L1185)：`overwrite` 时替换旧表，同 UUID 保留表 id，“Files of the replaced table are kept”。

**对设计的影响：** 先复制后注册；计划阶段预先检查属性、格式版本、UUID 和名字冲突，生成对应的 `blocked` 原因码；增量同步用 `overwrite: true`。

## M2：`s3a://` 与 warehouse 重叠规则

- [`service/storage/s3.rs` L139–L145、L302–L304](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/service/storage/s3.rs#L139-L145)：`allow_alternative_protocols` 打开后才接受 `s3a`、`s3n`；
- [`service/storage/mod.rs` L1305](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/service/storage/mod.rs#L1305)：`is_allowed_location` 在 scheme 不同时会替换基础位置的 scheme 后再比较；
- [`s3.rs` L309–L331](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/service/storage/s3.rs#L309-L331)：两个 warehouse 只有在桶、region、endpoint 都相同时才可能重叠。所以按源桶名在 RustFS 上建新桶、新 warehouse，不会和 `lake` 冲突。

**对设计的影响：** v1.1 的 T27 把 s3a 表标为 `blocked: alt-scheme`；T28 加 `--allow-alternative-schemes`，在目标 warehouse 上打开该开关。

## M3：iceberg-rust 的 register_table

- `Catalog::register_table(&TableIdent, metadata_location)`：[`iceberg-0.11.0/src/catalog/mod.rs` L121](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/catalog/mod.rs#L121)；
- REST 实现写死 `overwrite: Some(false)`：[`catalog/rest/src/catalog.rs` L1341–L1362](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/catalog/rest/src/catalog.rs#L1341-L1362)；`RegisterTableRequest` 本身有 `overwrite` 字段：[`types.rs` L314–L321](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/catalog/rest/src/types.rs#L314-L321)。2026-12-08 查 `main` 分支仍为 `Some(false)`；用 `gh search issues/prs` 查过，没有相关 issue 或 PR。

**对设计的影响：** 注册改用 `reqwest` 直接调用 `POST /catalog/v1/{warehouse-id}/namespaces/{ns}/register`。上游 issue 草稿：[`docs/upstream/iceberg-rust-rest-register-overwrite.md`](upstream/iceberg-rust-rest-register-overwrite.md)。

## M4：枚举表引用的文件

- `Table::manifest_list_reader(&SnapshotRef)`、`Table::manifest_reader()`：[`table.rs` L307–L320](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/table.rs#L307-L320)；
- `ManifestList::entries`、`Manifest::entries`、`DataFile::file_path`；
- `TableMetadata::metadata_log`、`statistics_iter`、`partition_statistics_iter`：[`spec/table_metadata.rs` L320、L412–L420](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/table_metadata.rs#L320)；
- 上游 purge 的枚举顺序可作模板：[`catalog/utils.rs` `drop_table_data`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/catalog/utils.rs#L40)。

## M5：不经 catalog 读源表

- `StaticTable::from_metadata_file`：[`table.rs` L351–L380](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/table.rs#L351-L380)；
- OpenDAL S3 的 scheme 别名：`iceberg-storage-opendal-0.11.0/src/resolving.rs` L43–L60（`s3`、`s3a`、`s3n` 都解析为 `s3`）。

## M6：HMS 发现

- `iceberg-catalog-hms 0.11.0`（crates.io）依赖 `hive_metastore ^0.2.0`、`volo-thrift ^0.10.8`、`pilota ^0.11.10`；
- `list_tables` 直接返回 `get_all_tables` 的结果，不过滤（`src/catalog.rs` L478–L495）；`load_table` 用 `get_table` 后读参数 `metadata_location`（L580–L593，`src/utils.rs` L251–L267）；`register_table` 未实现（L718）；
- iceberg-rust 的 HMS 测试镜像：[`dev/hms/Dockerfile`](https://github.com/apache/iceberg-rust/blob/v0.11.0/dev/hms/Dockerfile)，`FROM apache/hive:3.1.3`，与 J 栈相同；
- `hive_metastore` crate 最新版为 `0.4.0`（[Xuanwo/hive_metastore_rs](https://github.com/Xuanwo/hive_metastore_rs)，2026-12-04 发布），已改为纯 Rust 实现，详见 M12。T27 直接使用 0.4，不经 `iceberg-catalog-hms`。

**对设计的影响：** 直接用 `hive_metastore` 读表参数，自行区分 Iceberg 表、非 Iceberg 表和视图；不依赖 `iceberg-catalog-hms`，它不暴露原始参数。

## M7：路径与 endpoint

J 栈中 Spark 用 `S3FileIO` 写出的路径形如 `s3://lake/<...>`（见 `bench/stacks/README.md` 中注册 TPC-H 表时提取的 `metadata-location`），endpoint 只出现在 Spark 配置 `spark.sql.catalog.hms.s3.endpoint` 中，不写进元数据。iceberg-rust 的 `FileIO` 同样从属性 `s3.endpoint` 取 endpoint。

**对设计的影响：** 选定方案 A（同名复制），见 `docs/MIGRATION.md` D1。

**补充（M8 之后）：** 这一结论只适用于 S3 源且桶名、前缀不变的情况。HDFS 路径的 authority 是 namenode 或 nameservice，Lakekeeper 也没有 HDFS 存储配置（`StorageProfile` 只有 adls、onelake、s3、stackit、gcs，见 [`service/storage/mod.rs` L77–L102](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/service/storage/mod.rs#L77-L102)），所以 HDFS 源必须改写路径，见 M8–M11 和 `docs/MIGRATION.md` D1、D8。

## M8：Iceberg Java `RewriteTablePath`（1.12.0）

接口：[`api/.../actions/RewriteTablePath.java` L24–L58](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/api/src/main/java/org/apache/iceberg/actions/RewriteTablePath.java#L24-L58)。它有完整复制和增量复制两种模式（`startVersion`/`endVersion`），返回 staging 位置和 copy plan（源路径 → 目标路径）。

实现：[`core/.../RewriteTablePathUtil.java`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java)：

- [L122–L161 `replacePaths`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L122-L161)：
  - 改写 `location`、快照（manifest list 路径）、`metadata-log`、统计文件、分区统计文件；
  - `uuid`、`lastSequenceNumber`、schemas、specs、sort orders、`snapshotLog`、`refs`、`nextRowId` 原样传入；
- [L163–L176 `updateProperties`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L163-L176)：改写 `write.object-storage.path`、`write.folder-storage.path`、`write.data.path`、`write.metadata.path`；
- [L281–L345 `rewriteManifestList`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L281-L345)：
  - 复制每个 `ManifestFile`，只改路径（字段 0）和长度（字段 1）；
  - 本次没有改写的 manifest 沿用源长度（日志“keep their source length”）——见 `docs/MIGRATION.md` D8 第 3 点；
- [L509–L535 `writeDataFileEntry`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L509-L535)、[L537–L587 `writeDeleteFileEntry`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L537-L587)：
  - position delete 用改写后的大小；
  - equality delete 不含路径，只改 manifest 中的路径；
- [L589–L604 `appendEntryWithFile`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L589-L604)：ADDED/EXISTING/DELETED 分别用 `add`/`existing(file, snapshotId, dataSeq, fileSeq)`/`delete(file, dataSeq, fileSeq)`，保留快照 id 和序列号；
- [L627–L655 `newPositionDeleteEntry`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L627-L655)、[L668–L680](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L668-L680)：`referencedDataFile` 只对 DV 改写，v2 position delete 的该字段原样保留——见 D8 第 2 点；
- [L737–L792 `rewritePositionDelete`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L737-L792)：逐行改写 `file_path`；
- [L848–L853 `checkNoRowData`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L848-L853)：遇到 `row` 列有数据就报错；
- [L804 起 `rewriteDVFile`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L804)：DV 改写 blob 属性 `referenced-data-file`；
- [L886–L939 `newPath`/`relativize`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/RewriteTablePathUtil.java#L886-L939)：按 `/` 分段匹配前缀，不在前缀下就抛异常。

其他相关代码：

- `file_path` 列的上下界：[`util/ContentFileUtil.java` L100–L131 `replacePathBounds`](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/util/ContentFileUtil.java#L100-L131)。上下界相等时改写，否则置空。
- 统计文件：[`spark/v4.1/.../RewriteTablePathSparkAction.java` L453–L498](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/actions/RewriteTablePathSparkAction.java#L453-L498)。只进 copy plan，原样复制，并检查改写前后的数量和大小一致。

2026-12-08 用 `gh search issues/prs` 查过 “rewrite_table_path referenced_data_file”，没有结果。T31 用 Spark 写的 MoR 表确认 v2 `referenced_data_file` 是否真的被写出；确认后再起草上游 issue。

**对设计的影响：** rdl 的改写器照这套语义实现，不同之处见 `docs/MIGRATION.md` D8。

## M9：iceberg-rust 0.11 的 manifest 与 manifest list 写入

- [`spec/manifest/writer.rs`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest/writer.rs)：
  - `ManifestWriterBuilder::new` 和 `build_v1`/`build_v2_data`/`build_v2_deletes`/`build_v3_*`（L72–L186）都是公开的；
  - [L309 `add_file(data_file, sequence_number)`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest/writer.rs#L309)：状态 ADDED，快照 id 取 writer 的，文件序列号留空，读取时继承；
  - [L340 `add_delete_file`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest/writer.rs#L340)、[L373 `add_existing_file(data_file, snapshot_id, seq, file_seq)`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest/writer.rs#L373)：保留原快照 id 和序列号；
  - [L395–L401](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest/writer.rs#L395-L401)：EXISTING/DELETED 条目没有两个序列号时报错。v1 表的条目没有序列号，这是 T31 要实测的风险；
  - [L428 `write_manifest_file`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest/writer.rs#L428)：返回的 `ManifestFile` 带实际 `manifest_length`。它的 `sequence_number` 是 UNASSIGNED，`added_snapshot_id` 取 writer 的，写 manifest list 前要换回源值；
  - `add_entry`、`add_existing_entry` 等 `pub(crate)` 方法不可用，公开方法已足够。
- [`spec/manifest/data_file.rs` L35–L185](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest/data_file.rs#L35-L185)：`DataFile` 派生 `Builder`，setter 公开，字段可以逐个从 getter 复制。
- [`spec/manifest_list/writer.rs`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest_list/writer.rs)：
  - `v1`/`v2`/`v3`（L58–L130）、[L173 `add_manifests`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest_list/writer.rs#L173)都是公开的；
  - [L207–L234 `assign_sequence_numbers`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest_list/writer.rs#L207-L234)：只在序列号为 UNASSIGNED 时才分配，所以传入源序列号就会原样保留；
  - [L238 `assign_first_row_id`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest_list/writer.rs#L238)：v3 会给 data manifest 分配行 id。这是 D8 在改写时把 v3 标为 blocked 的原因之一。
- `ManifestFile` 的字段全是 `pub`：[`spec/manifest_list/manifest_file.rs` L28–L106](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/spec/manifest_list/manifest_file.rs#L28-L106)。
- Puffin：[`puffin/mod.rs` L24–L54](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/puffin/mod.rs#L24-L54) 导出 `PuffinReader`、`PuffinWriter`。v1.1 不改写 Puffin 内容，用不到它。

**对设计的影响：** 不需要自己写 Avro 编码器。读回检查（D8）兜底序列号继承之类的细节。

## M10：iceberg-rust 0.11 的可插拔存储

- [`io/storage/mod.rs` L72–L141](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/iceberg/src/io/storage/mod.rs#L72-L141)：`Storage` trait（exists/metadata/read/reader/write/writer/delete…）和 `StorageFactory` trait 都是公开的；
- `iceberg-storage-opendal 0.11.0` 的 features 只有 memory、fs、s3、gcs、oss、azdls（[`crates/storage/opendal/Cargo.toml`](https://github.com/apache/iceberg-rust/blob/v0.11.0/crates/storage/opendal/Cargo.toml)），没有 HDFS；它依赖 `opendal ^0.58`。

**对设计的影响：** T32 为 HDFS 自己实现 `Storage`，按 scheme 与 OpenDAL S3 存储组合，见 D9。

## M11：不用 JVM 的 HDFS 客户端

`hdfs-native`（[Kimahriman/hdfs-native](https://github.com/Kimahriman/hdfs-native)，crates.io 最新 0.15.1，2026-11-17；以下引用 commit `e420666`）：

- [README](https://github.com/Kimahriman/hdfs-native/blob/e42066648be115dd05fc90570af24309e606c86f/README.md)：
  - L29–L46：支持 Name Services、observer 读、ViewFS、RBF、GSSAPI 和 DIGEST-MD5 SASL、delegation token 与 Hadoop 凭据文件、datanode SASL 和传输加密；KMS 加密区要开 `kms` feature；
  - L48–L101：GSSAPI 在运行时动态链接 `libgssapi_krb5`，Windows 上用 MIT Kerberos 的 `gssapi64.dll`；
  - L120–L145：读取 `HADOOP_CONF_DIR`，支持 `dfs.ha.namenodes.*`、failover proxy provider、`dfs.client.use.datanode.hostname`；
- [`.github/workflows/rust-test.yml` L26–L30](https://github.com/Kimahriman/hdfs-native/blob/e42066648be115dd05fc90570af24309e606c86f/.github/workflows/rust-test.yml#L26-L30)：测试矩阵为 ubuntu、macos、windows；
- [`rust/hadoop-native/src/security/user.rs` L18–L20、L138–L150](https://github.com/Kimahriman/hdfs-native/blob/e42066648be115dd05fc90570af24309e606c86f/rust/hadoop-native/src/security/user.rs#L138-L150)：读取 `HADOOP_USER_NAME` 和 `HADOOP_TOKEN_FILE_LOCATION`；
- [`rust/hdfs-native/build.rs`](https://github.com/Kimahriman/hdfs-native/blob/e42066648be115dd05fc90570af24309e606c86f/rust/hdfs-native/build.rs) 与 [`Cargo.toml` `[features]`](https://github.com/Kimahriman/hdfs-native/blob/e42066648be115dd05fc90570af24309e606c86f/rust/hdfs-native/Cargo.toml)：只有打开 `generate-protobuf` feature 才会调用 `prost-build` 和 `protobuf-src`；默认构建使用预生成代码，不需要 protoc 和 C++ 编译器。`kms` feature 默认关闭。

OpenDAL 0.58 的两个 HDFS 服务：

- `opendal-service-hdfs-native 0.58.0` 依赖 `hdfs-native ^0.13`，配置只有 `root`、`name_node` 和透传 `options`（[`core/services/hdfs-native/src/config.rs`](https://github.com/apache/opendal/blob/v0.58.0/core/services/hdfs-native/src/config.rs)）；
- `services-webhdfs` 的配置只有一个 `endpoint`，另有 `user_name`、`delegation`（[`core/services/webhdfs/src/config.rs` L25–L41](https://github.com/apache/opendal/blob/v0.58.0/core/services/webhdfs/src/config.rs#L25-L41)）；请求只附加 `user.name` 或 delegation token，没有 SPNEGO（[`core.rs`](https://github.com/apache/opendal/blob/v0.58.0/core/services/webhdfs/src/core.rs)）。

**对设计的影响：** 选 `hdfs-native` 直接用，见 D9。Kerberos 只走 token（D10，开发者 2026-12-08 确定）。

## M12：`hive_metastore` 0.4 与 Kerberos

- [README](https://github.com/Xuanwo/hive_metastore_rs/blob/v0.4.0/README.md)：
  - 纯 Rust 实现，“does not depend on a Thrift framework, a C compiler, or a system Kerberos library”；
  - 0.4 移除了 volo/pilota；
  - 认证方式有无认证、`set_ugi`、SASL PLAIN，以及通过伴随 crate 实现的 Kerberos GSSAPI；
- [PLATFORM.md](https://github.com/Xuanwo/hive_metastore_rs/blob/v0.4.0/PLATFORM.md)：
  - 核心 crate 在 Linux x86_64、macOS、Windows 上为 Tier 1；
  - `hive_metastore_kerberos` 只在 Linux 上实现，macOS 和 Windows 上返回 `UnsupportedMechanism`，不支持静态链接 MIT Kerberos；
  - 测过 HMS 2.3.7、3.1.3、4.0.0；MSRV 1.85；
- 多 URI 故障切换：上游 [issue #40](https://github.com/Xuanwo/hive_metastore_rs/issues/40)（已关闭，0.4 实现）。

**对设计的影响：** T27 用 `hive_metastore` 0.4 核心 crate，不引入 Kerberos 伴随 crate。开启 GSSAPI 的 HMS 用 `--tables-file`（D2、D10）。
