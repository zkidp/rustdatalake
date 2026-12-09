# T39 通用 Iceberg REST catalog 连接

- **里程碑：** M10 企业平台对标（设计见 `docs/ENTERPRISE.md`）
- **前置：** 无。不需要任何云平台账号。
- **机器：** 单元测试在本机；Docker 集成测试在 `rdl-dev`，锁内运行（`rdl-dev2` 留给 T33–T37）。
- **可改动的范围：**
  - `crates/rdl-common/`（配置）；
  - `crates/rdl-sql/src/lakekeeper.rs`，以及从中抽出的公共连接代码；
  - `crates/rdl-loader/src/lib.rs` 中的 `connect`；
  - `crates/rdl-cli/` 中 `sql`、`seed`、`status` 的连接部分；
  - 各 crate 的 `Cargo.toml`（只为启用 opendal 存储 feature）；
  - `deploy/` 下新增的测试用 compose；
  - `README.md`、`README_ZH.md`；
  - `docs/upstream/`（SigV4 草稿）、`docs/reports/T39.md`。
- **不在本卡：**
  - `compactor/`（单独的 nightly crate）；
  - `crates/rdl-migrate/`；
  - `crates/rdl-bench/`；
  - `rdl up/down/init` 的本地栈逻辑。

  这些代码继续只连本地 Lakekeeper，行为不变。

## 背景

`docs/ENTERPRISE.md` 的 E1 要求 rdl 能连上 Databricks Unity Catalog、Snowflake（Horizon 和 Open Catalog）等平台的 Iceberg REST 接口。现状（2026-12-10 核对）：

- `rdl-sql` 的 `connect_catalog`（`crates/rdl-sql/src/lakekeeper.rs`）写死了 `{RDL_LAKEKEEPER_URL}/catalog`，并请求凭据下发（`X-Iceberg-Access-Delegation: vended-credentials`）。拿到下发的凭据后，它仍会把存储地址改写成本机 RustFS 地址，并强制 path-style、固定 region、禁止读取 AWS 配置和实例元数据。这些在本地栈上是对的，连外部平台就是错的。
- `rdl-loader` 的 `connect` 另写了一份，用 `client-managed` 加 RustFS 静态密钥。
- 配置全部来自 `deploy/.env` 和环境变量（`rdl_common::Config::from_project`），只有 Lakekeeper 和 RustFS 两组参数。
- iceberg-rust 0.11 的 REST 客户端支持：
  - OAuth2 client credentials（`credential`、`oauth2-server-uri`、`scope`）；
  - 固定 token（`token`）；
  - 自定义请求头（`header.*`）。

  它**不支持 SigV4**（AWS Glue、S3 Tables 需要）。
- `iceberg-storage-opendal` 只启用了 `opendal-s3`。Azure（`abfss://`）和 GCS（`gs://`）读不了。

## 第 1 步：配置

新增一种 catalog 模式。默认模式保持现状，现有用户不需要改任何配置。

| 变量 | 取值 | 说明 |
| --- | --- | --- |
| `RDL_CATALOG_KIND` | `local`（默认）或 `rest` | `local`：现有 Lakekeeper + RustFS 行为，一行不变 |
| `RDL_CATALOG_URI` | URL | `rest` 模式必填，即 REST catalog 的根地址（不自动拼 `/catalog`） |
| `RDL_WAREHOUSE`、`RDL_NAMESPACE` | 沿用现有变量 | 两种模式都用 |
| `RDL_CATALOG_AUTH` | `none`、`token`、`oauth2` | `rest` 模式下的认证方式 |
| `RDL_CATALOG_TOKEN` | 字符串 | `token` 方式 |
| `RDL_CATALOG_CREDENTIAL` | `client_id:client_secret` | `oauth2` 方式 |
| `RDL_CATALOG_OAUTH2_URI` | URL | 可选；不设时按 iceberg-rust 的默认规则 |
| `RDL_CATALOG_SCOPE` | 字符串 | 可选，默认 `catalog`。Snowflake Open Catalog（基于 Polaris）一般要写 `PRINCIPAL_ROLE:ALL` 一类的值 |
| `RDL_CATALOG_HEADER_<NAME>` | 字符串 | 原样作为 `header.<NAME>` 传给 REST 客户端。环境变量名里不能有 `-`，转换规则（`_` 与 `-` 的对应）由你设计并写进 README |
| `RDL_CATALOG_ACCESS_DELEGATION` | `vended-credentials`（默认）、`none` | `none`：不请求下发，存储用本机凭据 |

要求：

- 配置错误时给出清楚的报错：`rest` 模式缺少地址、`oauth2` 缺少 credential、认证方式和参数不匹配等。
- **凭据不能出现在任何输出中：** 日志、`Debug`、错误信息、`rdl status` 都不能打印 token、client secret 或存储密钥。用单元测试覆盖 `Debug` 和错误信息。

## 第 2 步：统一连接代码

- 把 `rdl-sql` 和 `rdl-loader` 的两份连接代码合成一份公共函数，放在合适的位置（例如 `rdl-common`；如果依赖关系不合适，可以新建一个小 crate，在报告中说明理由）。
- `local` 模式保持两者现有的差异：`rdl-sql` 用凭据下发并改写到本机 RustFS 地址；loader 用 `client-managed` 加静态密钥。改动后，现有测试和 `it_e2e` 的行为必须完全一致。
- `rest` 模式：
  - 不改写存储地址，不强制 path-style 和 region，用 catalog 返回的表属性和下发的凭据。
  - 没有下发凭据时，按存储类型使用本机标准凭据链：
    - S3：AWS 环境变量、profile、实例角色（不能再设 `S3_DISABLE_CONFIG_LOAD`、`S3_DISABLE_EC2_METADATA`）；
    - ADLS 和 GCS：按 opendal 支持的方式，在 README 中列出。
  - catalog 返回 `s3.remote-signing-enabled=true` 这类远程签名属性时，如果 iceberg-rust 0.11 不支持，要明确报错“不支持远程签名”，不能静默失败。
- 按表的 location 选择存储：`s3://`、`s3a://` 走 S3；`abfss://` 走 ADLS；`gs://` 走 GCS。启用 `opendal-azdls`、`opendal-gcs` 两个 feature。新增依赖和二进制体积变化写进报告。
- 只有 `rdl sql`（含 `INSERT INTO`）和 `rdl seed`（写入）走新代码。`rdl status` 在 `rest` 模式下只检查 catalog 能否连上、warehouse 是否存在，不检查本地容器。`rdl up/down/init/compact` 在 `rest` 模式下明确报错“该命令只用于本地栈”。

## 第 3 步：本地测试环境（不需要云账号）

在 `deploy/` 下新增一个测试用 compose，与现有本地栈分开：

- **OAuth2 catalog：** 用 Apache Polaris（Snowflake Open Catalog 就是基于它）。固定镜像 digest，写进 `versions.lock`。存储用 RustFS 或 MinIO。
  - 优先验证 Polaris 的凭据下发；如果它在 S3 兼容存储上下发不了，就用 `RDL_CATALOG_ACCESS_DELEGATION=none` 加静态密钥，并在报告中说明。
- **Lakekeeper `rest` 模式：** 用现有 Lakekeeper 栈，但以 `rest` 模式连接（`RDL_CATALOG_KIND=rest`，地址写全），验证与 `local` 模式读到的结果相同。
- **存储模拟器（尽量做，不阻塞）：** Azurite 对 ADLS Gen2（dfs 接口）的支持有限，fake-gcs-server 是否兼容 opendal 也需要实测。能跑通就加进测试，跑不通就在报告中写明原因，留到 T40 用真实账号验证。

## 第 4 步：测试

- **单元测试：**
  - 配置解析：各认证方式、缺参报错、请求头转换；
  - 凭据不外泄；
  - 按 location 选择存储；
  - `local` 模式生成的 REST 属性与改动前完全相同（用快照或逐项断言）。
- **集成测试 `it_catalog_rest`**（`#[ignore]`，在 `rdl-dev` 上锁内运行，加入 AGENTS.md 的手动测试列表）：
  1. 起 Polaris 测试栈。用 `rdl seed`，以 `rest` 模式和 OAuth2 写入 TPC-H SF0.1（或 bank SF1 中较小的几张表）。
  2. 用 `rdl sql` 查询，结果与本地栈的同一份数据逐行一致。
  3. `INSERT INTO` 之后再读，新快照可见。
  4. 用错误的 client secret 连接，得到清楚的认证错误，且错误信息里没有 secret。
  5. 以 `rest` 模式连接现有 Lakekeeper 栈，重复第 2 步。
  6. 锁内最后一步清理所有测试容器和数据卷。
- 现有测试全部不受影响：`cargo test --workspace`；在 `rdl-dev` 上跑完整版 `it_e2e`。

## 第 5 步：SigV4（只调研，不实现）

AWS Glue 和 S3 Tables 的 Iceberg REST 接口要求 SigV4 签名，签名服务名分别是 `glue`、`s3tables`。iceberg-rust 0.11 不支持。

1. 在 apache/iceberg-rust 查重：有没有 SigV4 相关的 issue 或 PR，以及当前状态和维护者的态度。
2. 比较两种方案：
   - **(a)** 在本项目里实现：在 REST 客户端外包一层请求签名。查清 0.11 是否允许注入自定义 HTTP 客户端或中间件；不允许的话，这条路要 fork，写明代价。
   - **(b)** 给上游提 PR。参考 Java 和 PyIceberg 的 `rest.sigv4-enabled`、`rest.signing-name`、`rest.signing-region` 属性，写出实现方案。
3. 把查重结论和方案比较写进报告。如果上游没有相关 issue，在 `docs/upstream/iceberg-rust-rest-sigv4.md` 起草 issue（只起草，不发布），并加进 `docs/upstream/README.md` 的跟踪表。
4. 由开发者决定走哪条路，本卡不写实现。

## 文档

- 在 README（中英文）新增“连接外部 Iceberg catalog”一节，写明变量、认证方式、存储凭据的来源，并给出示例：
  - 本地 Polaris（已验证）；
  - Databricks Unity Catalog（地址形如 `https://<workspace>/api/2.1/unity-catalog/iceberg-rest`，用个人访问令牌或 OAuth）；
  - Snowflake Open Catalog 和 Horizon。

  示例中的地址、warehouse 名都用占位符。Databricks 和 Snowflake 的示例明确标注“未在真实账号上验证，T40 验证”。
- 写一个“已知不支持”的列表：SigV4、远程签名，以及本卡没能用模拟器验证的存储。

## 验收

| 项 | 方法 | 标准 |
| --- | --- | --- |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 默认行为不变 | 单元测试（`local` 模式属性逐项断言）+ `rdl-dev` 上完整 `it_e2e` | 与改动前一致 |
| OAuth2 | `it_catalog_rest`（Polaris） | 读、写、错误凭据三类用例全部通过 |
| `rest` 模式连 Lakekeeper | `it_catalog_rest` | 结果与 `local` 模式逐行一致 |
| 凭据安全 | 单元测试 + 人工检查日志 | 任何输出中都没有密钥 |
| 存储 | 单元测试；模拟器尽量做 | 按 location 选对存储；模拟器结果如实记录 |
| SigV4 | 报告 + 上游草稿 | 查重结论、两种方案的比较 |

## 停止规则

- 抽出公共连接代码后，`local` 模式行为有变化且 1 小时内修不好：停下汇报，不要为了通过测试改断言。
- Polaris 无法在本地起来，或 iceberg-rust 0.11 的 OAuth2 与它不兼容：先查清是哪一边的问题。属于 iceberg-rust 缺陷的，查重后起草上游 issue，然后停下汇报。
- 需要升级 iceberg-rust 或 DataFusion 的版本才能完成：停下汇报，不要自行升级。

## 交付

- 一个 PR，分支 `task/T39-rest-catalog`。
- 报告 `docs/reports/T39.md`（按 `docs/tasks/_REPORT_TEMPLATE.md`），必须包括：
  - 配置表；
  - 连接代码的结构说明；
  - 新增依赖和二进制体积变化；
  - Polaris 版本与凭据下发的结论；
  - 存储模拟器的结果；
  - SigV4 调研结论；
  - `it_catalog_rest` 输出摘要与占锁时长。
