# 企业平台对标设计：互通性与托管服务成本

- **日期：** 2026-12-10
- **状态：** 设计，待开发者确定（见文末“待开发者确定”）
- **关系：** 与 T29/T38（银行批量）、T30/T33–T37（实时反欺诈）并行。T29 和 T30 回答“同样硬件上引擎差多少”；本设计回答企业采购时真正问的两个问题。

## 背景与定位

目前澳洲企业的数据平台以 Databricks 和 Snowflake 为主，配合 dbt、Airflow、托管 Spark，以及 AWS、Azure、GCP 的原生数据服务；Microsoft Fabric 的采用也在增加。

这些企业评估 rustdatalake 时会问：

1. **能不能和现有平台共存？** 企业不会一次迁走。rdl 读写的表，Databricks、Snowflake、Athena、Fabric 能不能直接用；反过来，它们的表 rdl 能不能用。
2. **同一个作业，比现在花的钱少多少？** 关心的是账单，不是 CPU 秒。
3. **能不能接进现有工作流？** dbt 模型、Airflow DAG 能不能调用 rdl。

**定位：** rdl 不是 Snowflake 或 Databricks 的整体替代品，而是**同一份 Iceberg 数据上更便宜的引擎**：把每日批量、实时特征这类成本高、逻辑固定的作业搬到 rdl，交互式分析和 BI 继续留在现有平台。Iceberg 加 REST catalog 是两边共用的数据层。主流平台现在都提供了 Iceberg 接口，这个定位才成立。

**现有基准不变：** 开源 Spark（J 栈）和 Flink 继续作为引擎基线。Databricks Runtime 的内核是 Spark，EMR、Glue、Dataproc 跑的也是 Spark，AWS 与 Confluent 的托管 Flink 跑的是 Flink。开源基线可复现、配置透明，用来回答引擎本身的差距。本设计在它之上增加两部分：**互通性（E1）**和**托管服务成本（E2）**。第 3 个问题（生态接入）另写设计，见文末。

## 各平台的 Iceberg 接口（2026-12-10 核实，正式开工前重新核实）

| 平台 | 外部引擎接入 Iceberg 的方式 | 外部引擎能写吗 | 认证 | 来源 |
| --- | --- | --- | --- | --- |
| Databricks | Unity Catalog 的 Iceberg REST 端点 `/api/2.1/unity-catalog/iceberg-rest` | managed Iceberg 表可读可写；foreign Iceberg 表与开启 Iceberg 读取的 Delta 表只读 | OAuth 或个人访问令牌；支持凭据下发（vended credentials） | [Databricks 文档](https://docs.databricks.com/aws/en/external-access/iceberg) |
| Snowflake（Snowflake 管理的表） | Horizon 的 Iceberg REST 接口 | 可读可写（v2、v3 表；2026-05-26 GA） | OAuth | [发布说明](https://docs.snowflake.com/en/release-notes/2026/other/2026-05-26-tables-iceberg-query-using-external-query-engine-snowflake-horizon-writes-ga) |
| Snowflake（读写外部 catalog 的表） | catalog-linked database 连接外部 Iceberg REST catalog（如我们的 Lakekeeper） | Snowflake 可以写外部 catalog 中的表（2025-10-17 GA） | 由 Snowflake 侧配置 catalog integration | [发布说明](https://docs.snowflake.com/en/release-notes/2025/other/2025-10-17-iceberg-external-writes-cld-ga) |
| AWS S3 Tables | `https://s3tables.<region>.amazonaws.com/iceberg` | 可读可写 | **SigV4**（签名服务名 `s3tables`） | [AWS 文档](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html) |
| AWS Glue Data Catalog | `https://glue.<region>.amazonaws.com/iceberg` | 可读可写 | **SigV4**（签名服务名 `glue`）+ Lake Formation 权限 | [AWS 文档](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-glue-endpoint.html) |
| Microsoft Fabric | OneLake 快捷方式指向 Iceberg 表目录，自动生成虚拟 Delta 元数据；另有 OneLake 的 Iceberg REST 接口 | 快捷方式方向：Fabric 只读；OneLake REST 接口：只读元数据 | Entra ID | [OneLake 文档](https://learn.microsoft.com/fabric/onelake/onelake-iceberg-tables) |

**rdl 目前能接入哪些（2026-12-10 核对代码）：**

- `rdl-sql`、`rdl-loader` 的 catalog 连接是按 Lakekeeper 写的：使用凭据下发，并把对象存储地址改写为本地 RustFS 地址。
- iceberg-rust 0.11 的 REST 客户端支持 OAuth2 client credentials（`credential`、`oauth2-server-uri`、`scope`）、固定 token、自定义请求头（`header.*`），**不支持 SigV4**。所以 Databricks 和 Snowflake 的接口原则上能连；Glue 和 S3 Tables 连不上。
- 存储只开了 `opendal-s3`。`iceberg-storage-opendal` 有 `opendal-azdls` 和 `opendal-gcs` 两个 feature，但我们没有启用。所以 Azure 上的 Databricks 和 Fabric 的 ADLS/OneLake 路径，以及 GCS，目前都读不了。

## E1：互通矩阵

### 要测的方向

| 方向 | 说明 | 例子 |
| --- | --- | --- |
| A：rdl 用对方的 catalog | rdl 作为外部引擎，连对方的 Iceberg REST 接口读写 | rdl 连 Unity Catalog，读写 managed Iceberg 表 |
| B：对方用 rdl 的 catalog | 对方连我们的 Lakekeeper，读写 rdl 建的表 | Snowflake catalog-linked database 指向 Lakekeeper |
| C：共享存储、不共享 catalog | 对方直接读表目录，不经过 catalog | Fabric OneLake 快捷方式指向 S3 上 rdl 写的表目录 |

### 平台与方向

| 平台 | A | B | C | 优先级 |
| --- | --- | --- | --- | --- |
| Databricks on AWS | 测 | 测（如果 Unity Catalog 能联邦外部 Iceberg REST catalog；开工时核实） | — | 1 |
| Snowflake on AWS | 测（Horizon REST） | 测（catalog-linked database） | — | 1 |
| AWS Athena / Glue / S3 Tables | 测（需先实现 SigV4） | — | — | 2 |
| Microsoft Fabric | 测（OneLake REST，只读） | — | 测（快捷方式） | 3 |
| Databricks on Azure | 测（需启用 ADLS） | — | — | 3 |

### 每格测试内容

每个“平台 × 方向”跑同一组用例，结果记为 通过 / 失败 / 不支持（附错误原文）：

1. 读：全表扫描，以及按分区列、按非分区列过滤；结果与参考实现逐行比对。
2. 追加写（`INSERT INTO`），对方马上能读到新快照。
3. 行级删除和更新：对方写入的删除文件（position delete、equality delete，以及 v3 的 deletion vector），rdl 能否正确读取；rdl 写入的删除文件，对方能否正确读取。
4. schema 演进：加列、改列名、类型提升。
5. 分区演进。
6. 时间旅行：按快照 ID、按时间点读取。
7. 格式版本：v2 和 v3 表各一组。
8. 小文件合并：rdl compactor 合并对方写的表，之后对方仍能正确读写。

数据用 T29 的银行模拟数据 SF1，不涉及任何真实数据。

### rdl 需要的改动（E1 的代码部分）

1. **通用 catalog 连接：** `rdl` 的配置支持任意 Iceberg REST catalog：地址、warehouse、认证方式（OAuth2 client credentials、token、自定义请求头）、是否使用凭据下发。拿到下发的凭据时**不能**再改写存储地址。现有 Lakekeeper 加 RustFS 的行为保持不变，作为一种预设。
2. **SigV4：** iceberg-rust 0.11 不支持，需要实现。先查上游有无相关 issue 或 PR：有就参与，没有就起草。实现前先评估是在本项目里包一层请求签名，还是直接给上游提 PR，由开发者决定。
3. **ADLS 与 GCS：** 启用 `opendal-azdls`、`opendal-gcs`，并验证 `abfss://` 和 `gs://` 路径。
4. 所有凭据只从环境变量或本机配置文件读取，不写进仓库、日志、报告。

## E2：托管服务成本对比（先做批量）

### 负载与数据

- **负载：** T29 的分行每日损益作业（P1–P12，包括 P8 写回 Iceberg）。
- **规模：** SF10。T38 让 R 栈跑完 SF10 之后，再加 SF100（约 30 GB Parquet，更接近真实银行规模）。
- **数据：** 同一份 Iceberg 表，放在同一个区域的同一个对象存储桶，只生成一次。各平台通过 E1 验证过的方式读取。不允许为某个平台另外生成数据或换文件格式（例如转成 Delta）。

### 对比对象

| 组 | 平台 | 计算方式 | 计费口径 |
| --- | --- | --- | --- |
| rdl | 云主机上的 R 栈（DataFusion），对象存储用云厂商的 S3 | 按需实例，作业开始前启动、结束后停止 | 实例按秒计费 × 作业时长 |
| dbx-jobs | Databricks Jobs compute（经典计算） | 关闭 Photon、开启 Photon 各一组 | DBU + 底层实例 |
| dbx-sql | Databricks SQL warehouse（Serverless，Photon） | 规格从最小的开始试 | 按 DBU（含计算） |
| sf | Snowflake virtual warehouse | 规格从 X-Small 开始试 | credit × 单价（写明版本和区域） |
| emr（可选） | EMR Serverless 上的开源 Spark | — | vCPU 时 + 内存 GB 时 |
| athena（可选） | Athena（Glue catalog） | — | 按扫描字节数 |

Fabric 不参加成本对比：它按 capacity 计费，与按作业计费的口径不同，只放进 E1。

### 公平规则（预先约定）

1. **同一套 SQL：** 只允许为语法差异改写（例如日期函数的写法），每处改写都列在报告中；不允许为了性能改写查询。
2. **关掉结果缓存：** Snowflake 设 `USE_CACHED_RESULT = FALSE`，Databricks SQL 关闭查询结果缓存。磁盘缓存或本地缓存属于平台正常能力，不关，但要分别报告冷轮和热轮。
3. **选规格的规则：** 每个平台从最小规格开始，依次加大一档，选**在时限内跑完全部 12 条、且每次作业花费最少**的那一档。时限预先定为 30 分钟（每日批量作业的常见窗口），由开发者确认。各平台都按同一规则选，不按单条查询调参。
4. **各平台保持默认配置：** 不做厂商专属的调优（例如 Databricks 的 Liquid Clustering、Snowflake 的 Search Optimization），因为数据是同一份 Iceberg 表，物理布局对各平台相同。如果某平台的默认读取方式明显吃亏（例如需要刷新元数据），照实记录。
5. **正确性：** 每个平台的结果都与 T29 的参考结果逐行比对，不 MATCH 的作业不计成本。

### 测量

- 每次作业的耗时：冷轮 1 次，热轮 5 次。
- 每次作业的花费，**以平台账单为准**：
  - Databricks：`system.billing.usage`；
  - Snowflake：`WAREHOUSE_METERING_HISTORY`，以及按查询拆分的计费视图；
  - AWS：Cost Explorer 或用量报告；
  - rdl：实例按需单价 × 时长。
- 同时按价目表单价自行估算一遍，两者相差超过 10% 时找出原因。价目表单价注明查询日期和页面链接。
- 每日运行一次时的月度花费 = 单次花费 × 30 + 常驻成本。常驻成本包括 Lakekeeper 和 Postgres 的常驻实例，以及 Snowflake、Databricks 的最低计费单位。

### 实时部分（E2 第 2 阶段）

T37 完成后再做。W1 同步反欺诈的托管对照组：

- AWS Managed Service for Apache Flink；
- Databricks Structured Streaming 的实时模式（开工时核实它对有状态查询的支持情况）。

Snowflake 的 Dynamic Tables 和 Snowpipe Streaming 达不到亚秒级判定，做不了“判定后放行”的同步拦截，不参加。这一点在报告中作为结论写明，附依据。

## 发布与条款

- 默认只作内部参考，不公开发布。
- 如果要公开发布，必须先读各平台现行服务条款的原文，并把核对结果写进报告：
  - Snowflake 的 Acceptable Use Policy 有专门的 Benchmarking 一节，允许做基准测试，但要遵守文中的限制；
  - Databricks 在 2021 年宣布从服务条款中删除 DeWitt 条款，但现行的 MCSA，以及 AI 相关政策中关于披露基准结果的要求，需要重新核对。
- 不论条款怎么写，公开发布时都附上完整的复现信息：数据生成器、SQL、平台规格与设置、日期、账单来源。

## 实现划分（任务卡）

| 卡 | 内容 | 依赖 | 是否花钱 |
| --- | --- | --- | --- |
| T39 | rdl 通用 Iceberg REST catalog 连接：OAuth2、token、请求头、凭据下发；启用 ADLS 和 GCS；SigV4 的上游查重与方案评估。本地用 Lakekeeper 加一个开启 OAuth2 的本地 catalog 测试 | 无 | 否 |
| T40 | E1 互通矩阵：Databricks、Snowflake（第 1 优先级），然后是 AWS 和 Fabric | T39；平台账号 | 少量 |
| T41 | E2 托管服务批量成本对比 | T38（R 栈跑完 SF10）、T40 中各平台的读取路径已打通；平台账号与预算 | 是 |
| T42 | E2 实时部分：托管 Flink 和 Databricks 实时模式 | T37、T41 | 是 |

T39 不需要任何账号，可以马上派发。

## 风险

- **花费失控：** 每张花钱的卡在开工前写出预算估算。云账号设预算告警，所有资源打标签，卡结束时删除；计算资源设自动停止。
- **功能变化快：** 上面的平台能力有不少是 2025–2026 年才 GA 或仍在预览的。每张卡开工时重新核实，遇到预览功能在报告中注明。
- **规模太小对 rdl 有利：** SF10 只有约 3 GB，托管平台的启动和最低计费单位占比大。因此要同时报告 SF100，并把“启动时间”和“纯执行时间”分开。
- **规模大时对 rdl 不利：** SF10 下 R 栈跑不完全部关联（T29）。T38 没有解决之前，T41 不开工。
- **口径争议：** 账单口径以平台自己的账单为准，估算只用来核对。

## 生态接入（另写设计）

SQL 服务端（Arrow Flight SQL 或 PostgreSQL 协议）、dbt adapter、Airflow operator 是独立的产品工作，不属于基准，排在 T38 之后另写设计 `docs/INTEGRATION.md`。E1 的结果会决定 dbt adapter 优先对接哪种 catalog。

## 待开发者确定

1. **云与区域：** 建议 AWS 悉尼（ap-southeast-2）。澳洲企业以 AWS、Azure 为主，Databricks 和 Snowflake 在 AWS 悉尼都有区域。现有云上基准脚本（T16）用的是 Google Cloud，要改为 AWS，或者两边都支持。
2. **账号与预算：** Databricks 和 Snowflake 用试用账号还是正式账号；E1 和 E2 的预算上限。
3. **结果是否公开：** 默认只内部参考。
4. **规模：** SF100 是否作为 E2 的主结果（建议是，前提是 T38 成功）。
5. **可选组：** 要不要加 EMR Serverless 和 Athena（AWS 原生、成本低，建议加）。
6. **SigV4：** 在本项目里实现，还是给 iceberg-rust 上游提 PR。
7. **批量作业的时限：** 30 分钟是否合适。
