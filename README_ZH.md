# RustDataLake

[English](README.md) | 中文

零 JVM 的湖仓一键脚手架：由单个 Rust CLI（`rustdatalake` / `rdl`）一条命令拉起 RustFS（对象存储）+ Lakekeeper（Iceberg REST catalog）+ DataFusion（批查询）+ RisingWave（流写入）+ `iceberg-compaction`（小文件合并），自动完成仓库初始化与 TPC-H 灌数，并提供对照 MinIO + Hive Metastore + Spark 的可复现基准套件。

> **安全提示：** 本栈默认**鉴权已关闭，仅限开发环境使用**。所有宿主机暴露端口均绑定 `127.0.0.1`，首次启动时自动生成随机凭据写入 `deploy/.env`（已加入 `.gitignore`），请勿暴露到公网或用于生产环境。

## 架构

```mermaid
flowchart LR
    subgraph sources["Sources"]
        K["Kafka / Redpanda topics"]
        HMS["Existing Hive Metastore<br/>+ S3 / HDFS tables"]
    end

    subgraph rdl["rdl CLI (single Rust binary)"]
        UP["rdl up / init / seed"]
        SQL["rdl sql<br/>(DataFusion)"]
        MIG["rdl migrate"]
        CMP["rdl compact"]
    end

    subgraph lake["Lakehouse (Docker Compose)"]
        RW["RisingWave<br/>streaming ingestion"]
        LK["Lakekeeper<br/>Iceberg REST catalog"]
        PG[("Postgres<br/>catalog metadata")]
        FS[("RustFS<br/>S3 object store")]
        IC["iceberg-compaction<br/>small-file compaction"]
    end

    K --> RW
    RW -- "Iceberg sink" --> LK
    HMS -- "plan / run / validate" --> MIG
    MIG --> LK
    UP -. "bootstrap + TPC-H seed" .-> LK
    SQL -- "REST catalog" --> LK
    LK --- PG
    LK -- "STS credentials" --> FS
    SQL -- "Parquet reads" --> FS
    RW -- "data files + state" --> FS
    CMP --> IC
    IC --> LK
```

除 Postgres 外，所有服务都用 Rust 编写，不需要 JVM。`rdl sql` 也可以连接任意外部 Iceberg REST catalog（见[连接外部 Iceberg catalog](#连接外部-iceberg-catalog)）。

### 适用场景

| 负载 | 适合程度 | 依据 |
| --- | --- | --- |
| 湖上批量分析（每日作业、TPC-H 类查询） | **强项**：比 Spark 快 2.8–4.8 倍，CPU 约为其四分之一 | [基准结论](#基准结论) |
| 准实时入湖（秒级到分钟级） | 已支持；专项基准进行中（[docs/INGEST.md](docs/INGEST.md)） | — |
| 毫秒级流式判定（刷卡反欺诈） | **不如 Flink**：内存更少，但引擎 CPU 约为 3 倍、特征延迟更高 | [实时反欺诈与反洗钱基准](#实时反欺诈与反洗钱基准) |
| 把现有 Hive + Spark 表迁到 Iceberg REST | 已支持（`rdl migrate`） | [从 Hive Metastore + Spark 迁移](#从-hive-metastore--spark-迁移migrating-from-hive-metastore--spark) |

## 基准结论

下表数字均来自 Google Cloud `c3-standard-8`（8 vCPU、32 GiB 内存；每套栈 8.00 CPU / 28 GiB cgroup 限额）主运行（`gcp-manual-20261206`，commit `87c04d5`，1 轮冷查 + 5 轮热查，22 条 TPC-H 查询）。经第二台独立虚拟机（`20261207t000351z-repeat`）复跑核验，7/7 组可比热轮中位数偏差均在 ±15% 以内。完整数据表、SVG 图表、原始 CSV 与方法说明见 [results/README.md](results/README.md)。

| 指标 | R 栈（RustFS + Lakekeeper + DataFusion） | M 栈（MinIO + Lakekeeper + DataFusion） | J 栈 `tuned`（MinIO + HMS + Spark） | J 栈 `default`（MinIO + HMS + Spark） |
| --- | --- | --- | --- | --- |
| SF1 热轮总中位数（22 条查询） | `6.06 s`（较 `j/tuned` 快 **`4.78×`**） | `4.59 s` | `28.95 s` | `34.97 s` |
| SF10 热轮总中位数（22 条查询） | `68.65 s`（较 `j/tuned` 快 **`2.77×`**） | `50.23 s` | `190.30 s` | `—`（`14` 次 OOM `FAIL`） |
| SF10 整栈 CPU 秒（1 冷 + 5 热） | `1,466.82 s` | `1,298.90 s` | `6,224.45 s`（R 栈的 `4.24×`） | `10,809.15 s` |
| 冷启动时间（SF1 / SF10） | `18.15 s` / `13.10 s` | `13.07 s` / `13.08 s` | `55.23 s` / `49.82 s` | `49.62 s` / `47.69 s` |
| 容器镜像压缩下载体积（`linux/amd64`） | `398.1 MiB`（含 `203.8 MiB` `rdl` 二进制合计 `601.9 MiB`） | `326.4 MiB`（含 `203.8 MiB` `rdl` 二进制合计 `530.2 MiB`） | `1,605.5 MiB` | `1,605.5 MiB` |
| SF10 峰值内存中位数 | `14,093.4 MiB`（`13.76 GiB`） | `14,451.7 MiB`（`14.11 GiB`） | `13,999.5 MiB`（`13.67 GiB`） | `8,268.9 MiB`（`14` 次 OOM `FAIL`） |
| SF1 峰值内存中位数 | `1,083.8 MiB` | `1,345.6 MiB` | `9,443.6 MiB` | `3,457.8 MiB` |
| 正确性 SF1 / SF10（`MATCH/MISMATCH/FAIL`） | `132/0/0` / `132/0/0` | `132/0/0` / `132/0/0` | `132/0/0` / `132/0/0` | `132/0/0` / `118/0/14` |

![TPC-H SF10 逐条查询耗时](results/charts/tpch_latency_sf10.svg)

| 峰值内存 | 冷启动 |
| --- | --- |
| ![各栈峰值内存](results/charts/memory.svg) | ![各栈冷启动时间](results/charts/cold_start.svg) |

来自 [results/README.md](results/README.md) 的关键说明：

- **R 栈比 M 栈慢 `1.22×–1.38×`：** 按热轮总中位数，R 栈（RustFS `1.0.7`）在 SF1 上比 M 栈（MinIO）慢 `1.32×`（主运行）/ `1.22×`（复跑）（`6.06 s` vs `4.59 s`；`6.08 s` vs `4.97 s`），在 SF10 上慢 `1.37×`（主运行）/ `1.38×`（复跑）（`68.65 s` vs `50.23 s`；`68.30 s` vs `49.39 s`）。经调查（[docs/reports/T20.md](docs/reports/T20.md)、[docs/reports/T23.md](docs/reports/T23.md)、[docs/reports/T24.md](docs/reports/T24.md)），页缓存命中的 1–4 MiB range GET 内核态 CPU 偏高 `2.4×–3.25×` 的主因是 RustFS 在 Linux 上将 mimalloc `purge_delay` 强制设为 `0`，详见 [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059)。上游已在 [rustfs/rustfs#10124](https://github.com/rustfs/rustfs/pull/10124) 修复，待 RustFS 发版后复测。
- **SF10 峰值内存三套完成栈接近（`~13.7–14.1 GiB`）：** SF10 下 R 栈（`13.76 GiB`）、M 栈（`14.11 GiB`）与 `j/tuned`（`13.67 GiB`）峰值内存中位数接近；R 栈的内存优势主要体现在 SF1 峰值（`1,083.8 MiB` 对 `j/tuned` 的 `9,443.6 MiB`）和空闲内存（SF1 `487.3 MiB` 对 `1,082.0 MiB`；SF10 `3,117.0 MiB` 对 `3,738.0 MiB`）。
- **制品体积口径：** 容器镜像体积采用 `linux/amd64` OCI/Docker manifest 压缩下载体积（栈内按 blob digest 去重；J 栈为 4 个固定基础镜像加 3 个固定 Maven JAR）。R 栈和 M 栈的总制品体积额外计入了未压缩的 `203.8 MiB` 宿主机 `rdl` release 二进制，口径对 R 和 M 偏保守（[docs/reports/T22.md](docs/reports/T22.md)）。

## 实时反欺诈与反洗钱基准

取银行的两类流处理负载，结果与参考实现逐行核对：

- **W1 刷卡反欺诈（同步）：** 按账户计算 10 秒分桶特征，判定服务对每笔交易读取特征。达标线：判定 p99 ≤ 100 毫秒，特征新鲜度 p99 ≤ 2 秒。
- **W2 反洗钱（异步）：** 计算集中转入、分散转出、拆分交易三类告警。达标线：告警 p99 ≤ 10 秒。

9 个组对比 RisingWave v3.1.2、Flink 2.3.1 和 Spark 4.1.4 Structured Streaming（各有默认和调优配置，消息队列为 Redpanda 或 Kafka）。所有被测栈都固定在一台 8 vCPU 云主机的同样 **2 个物理核**上；每个速率档 300 秒预热、600 秒测量，逐档加速直到不达标。完整结果见 [results/fraud/README.md](results/fraud/README.md)，报告见 [docs/reports/T37.md](docs/reports/T37.md)。

| 最高可持续速率 | RisingWave + Redis | Flink 调优 | Spark 调优 |
| --- | ---: | ---: | ---: |
| W1 刷卡反欺诈（笔/秒） | 500 | **2,000** | 1,000 |
| W2 反洗钱（事件/秒） | 1,000 | **5,000** | **5,000** |

| 1,000 事件/秒时 | RisingWave + Redis | Flink 调优 | Spark 调优 |
| --- | ---: | ---: | ---: |
| W1 特征新鲜度 p99 | 2,114 毫秒 | **33 毫秒** | 1,606 毫秒 |
| W1 整栈 CPU | 3.41 核 | **1.54 核** | 3.59 核 |
| W1 整栈内存（中位数） | **3.1 GiB** | 4.5 GiB | 4.6 GiB |
| 空闲时整栈内存 | **0.7–0.8 GiB** | 2.1–2.6 GiB | 1.6–2.0 GiB |

| W1 最高可持续吞吐 | W2 最高可持续吞吐 |
| --- | --- |
| ![W1 最高可持续吞吐](results/fraud/charts/max_sustainable_throughput_w1.svg) | ![W2 最高可持续吞吐](results/fraud/charts/max_sustainable_throughput_w2.svg) |

![每 1,000 TPS 的 CPU 与内存](results/fraud/charts/resource_per_1k_tps.svg)

结论：

- **毫秒级流式判定选 Flink 更合适。** RisingWave 的状态存在对象存储上，在这么小的资源下引擎 CPU 约为 Flink 的 3 倍。加大状态缓存后对象存储读取量降了 88%，积压仍未消除。
- **RisingWave 内存更少、运维更简单：** 整条流水线约 390 行 SQL，结果通过 Postgres 接口直接查询，并逐行一致地落进 Iceberg。
- **一部分差距来自我们的对象存储：** RustFS 在 768 MiB 内存上限下被 OOM 杀掉。总预算不变、给 RustFS 1,152 MiB 后，RisingWave 在 W1 1,000 笔/秒下达标，新鲜度 p99 为 392 毫秒（敏感性测试，不计入主表）。
- 这些结果已在 [RisingWave 讨论 #28407](https://github.com/orgs/risingwavelabs/discussions/28407) 分享给 RisingWave 团队。

## 组件列表

| 组件 | 角色 | 宿主机端口（仅 `127.0.0.1`） | 状态 |
| --- | --- | --- | --- |
| RustFS | S3 兼容对象存储（`lake`、`stream-state` 桶） | `9000` API、`9001` 控制台 | 常驻 |
| Postgres 16 | Lakekeeper 与 RisingWave meta 元数据库 | `5432` | 常驻 |
| Lakekeeper | Iceberg REST catalog（启用 STS 临时凭据） | `8181` | 常驻 |
| `rdl sql`（DataFusion） | 内嵌在 CLI 的批查询引擎与交互式 SQL 终端 | 无 | 内置 |
| RisingWave | 流处理写入 `demo.orders_rw` | `4566` | `--stream risingwave` |
| `iceberg-compaction` | 独立小文件合并守护进程与 `rdl compact` | 无 | `--compaction` |
| Arroyo | 流处理写入 `demo.orders_arroyo` | `5115` | **推迟到 v1.1**，见 [docs/reports/T10.md](docs/reports/T10.md) |

说明：执行 `rdl up --stream arroyo` 或 `rdl up --stream both` 会立即以退出码 `2` 失败并提示 Arroyo 推迟到 v1.1，不会启动任何容器。

## 前置条件

- **Docker**（含 Compose v2 插件，支持 `docker compose version`）
- **16 GB 内存**，约 **20 GB 可用磁盘**（容器镜像解压后约 13 GB，另需存放 TPC-H 数据）
- **Rust 工具链**（仅从源码安装时需要；版本由根目录 [`rust-toolchain.toml`](rust-toolchain.toml) 锁定）

## 快速开始

### 1. 安装 CLI

#### 方式一：下载预编译包（推荐）

从 [GitHub Releases](https://github.com/zkidp/rustdatalake/releases) 下载 `rustdatalake-<版本>-<目标>.tar.gz`（Windows 为 `.zip`）与 `SHA256SUMS`。支持以下目标平台：

- `x86_64-unknown-linux-gnu`
- `aarch64-unknown-linux-gnu`
- `x86_64-pc-windows-msvc`
- `aarch64-apple-darwin`
- `x86_64-apple-darwin`

用 `SHA256SUMS` 校验文件后解压并进入 `rustdatalake-<版本>/` 目录（包内已包含 `rustdatalake` 和 `rdl` 二进制以及 `deploy/`、`versions.lock`、`bench/`，无需克隆仓库）：

**bash**（Linux；macOS 可将 `sha256sum -c SHA256SUMS --ignore-missing` 替换为 `shasum -a 256 -c SHA256SUMS --ignore-missing`）

```bash
sha256sum -c SHA256SUMS --ignore-missing
tar -xzf rustdatalake-1.1.0-x86_64-unknown-linux-gnu.tar.gz
cd rustdatalake-1.1.0
```

**PowerShell**

```powershell
$archive = "rustdatalake-1.1.0-x86_64-pc-windows-msvc.zip"
$expected = (Select-String -Path SHA256SUMS -Pattern ([regex]::Escape($archive))).Line.Split()[0]
$actual = (Get-FileHash -Algorithm SHA256 $archive).Hash.ToLowerInvariant()
if ($actual -ne $expected.ToLowerInvariant()) { throw "Checksum mismatch: $actual != $expected" }
Expand-Archive -Path $archive -DestinationPath .
Set-Location rustdatalake-1.1.0
```

后续命令可使用 `./rdl ...`（Windows 为 `.\rdl.exe ...`）直接运行，或将解压目录加入 `PATH`。

#### 方式二：从源码安装

同时安装 `rustdatalake` 与短别名 `rdl`：

**bash**

```bash
git clone https://github.com/zkidp/rustdatalake.git
cd rustdatalake
cargo install --path crates/rdl-cli
```

**PowerShell**

```powershell
git clone https://github.com/zkidp/rustdatalake.git
Set-Location rustdatalake
cargo install --path crates/rdl-cli
```

### 2. 一键拉起、初始化、流写入与灌数

在解压后的发布目录或仓库根目录执行完整命令（拉起常驻栈 + RisingWave 流写入 + compaction 守护进程 + 灌入 TPC-H SF1 + 自动执行冒烟检查并在全部通过后打印“就绪”）：

**bash**

```bash
rdl up --stream risingwave --compaction --seed tpch-sf1
```

**PowerShell**

```powershell
rdl up --stream risingwave --compaction --seed tpch-sf1
```

> 提示：启用 `--compaction` 时，compactor 镜像默认从 `ghcr.io/zkidp/rdl-compactor` 拉取；设置环境变量 `RDL_COMPACTOR_BUILD=local` 时仍可从 `compactor/` 本机构建。

> **首次运行较慢：** 第一次 `rdl up` 要下载全部容器镜像（解压后约 13 GB，其中 RisingWave 镜像约 11 GB）。在一台全新的 4 vCPU / 16 GB 云主机上，上面的完整命令首次约 6 分钟就绪（`350 s`，其中启动 RisingWave 用了 `256 s`，主要是拉取镜像）；镜像已缓存后，同一命令 `94 s` 就绪。下载时间取决于网络。

若想先使用更小的 SF0.1 数据集快速体验（不启用 compaction）：

**bash**

```bash
rdl up --stream risingwave --seed tpch-sf0.1
```

**PowerShell**

```powershell
rdl up --stream risingwave --seed tpch-sf0.1
```

查看服务健康与表数量：

**bash**

```bash
rdl status
```

**PowerShell**

```powershell
rdl status
```

### 3. 三条示例查询

通过 DataFusion（`rdl sql`）查询刚写入的 TPC-H 批表与 RisingWave 流表（不带 `-e` 时进入交互式 SQL 终端）：

**bash**

```bash
# 1. 验证 TPC-H SF1 demo.lineitem 总行数（应为 6,001,215）
rdl sql -e "SELECT count(*) AS lineitem_rows FROM demo.lineitem"

# 2. 按退货标志与状态汇总营收（TPC-H 批分析）
rdl sql -e "SELECT l_returnflag, l_linestatus, count(*) AS cnt, round(sum(l_extendedprice * (1 - l_discount)), 2) AS revenue FROM demo.lineitem GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus"

# 3. 查询 RisingWave 持续写入的实时订单表 demo.orders_rw
rdl sql -e "SELECT count(*) AS order_cnt, round(sum(amount), 2) AS total_amount FROM demo.orders_rw"
```

**PowerShell**

```powershell
# 1. 验证 TPC-H SF1 demo.lineitem 总行数（应为 6,001,215）
rdl sql -e "SELECT count(*) AS lineitem_rows FROM demo.lineitem"

# 2. 按退货标志与状态汇总营收（TPC-H 批分析）
rdl sql -e "SELECT l_returnflag, l_linestatus, count(*) AS cnt, round(sum(l_extendedprice * (1 - l_discount)), 2) AS revenue FROM demo.lineitem GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus"

# 3. 查询 RisingWave 持续写入的实时订单表 demo.orders_rw
rdl sql -e "SELECT count(*) AS order_cnt, round(sum(amount), 2) AS total_amount FROM demo.orders_rw"
```

需要手动立即合并某张表的小文件时，可运行 `rdl compact demo.orders_rw`。

### 4. 清理

停止服务但保留数据卷，或停止并彻底清空所有数据卷：

**bash**

```bash
# 仅停止容器，保留数据
rdl down

# 停止容器并删除全部数据卷
rdl down --volumes --yes
```

**PowerShell**

```powershell
# 仅停止容器，保留数据
rdl down

# 停止容器并删除全部数据卷
rdl down --volumes --yes
```

## 从 Hive Metastore + Spark 迁移（Migrating from Hive Metastore + Spark）

`rdl migrate` 把注册在 Hive Metastore（HMS）、存放在 S3 兼容存储（MinIO 或任意 S3 端点）或 HDFS（含 HA nameservice，不依赖 JVM 或 libhdfs）上的 Iceberg 表迁到 rustdatalake：把表引用的全部文件复制到 RustFS（路径变化时自动改写 metadata、manifest 和 position delete 文件），在 Lakekeeper 中注册并保持快照历史不变，然后校验结果。它从不写源端的 metastore 和存储。设计见 [docs/MIGRATION.md](docs/MIGRATION.md)。

**不迁移的内容：** 非 Iceberg 的 Hive 表（Parquet/ORC/文本表）、Hive 视图和 Iceberg 视图。`rdl migrate plan` 会逐个列出并说明原因，对表还会提示如何先转成 Iceberg 表；全部 blocked 原因见 [docs/MIGRATION.md](docs/MIGRATION.md)。

**源凭据**只从环境变量读取，不接受命令行参数，也不会写进计划文件和日志：

| 环境变量 | 含义 |
| --- | --- |
| `RDL_MIGRATE_SOURCE_ACCESS_KEY_ID` | 源 S3 access key（S3 源必填） |
| `RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY` | 源 S3 secret key（S3 源必填） |
| `RDL_MIGRATE_SOURCE_SESSION_TOKEN` | 源 S3 session token（可选） |
| `HADOOP_USER_NAME` | 普通认证 HDFS 集群的用户名（可选） |
| `HADOOP_TOKEN_FILE_LOCATION` | 开启 Kerberos 的 HDFS 集群所用的 Hadoop delegation token 文件路径（由 `hdfs-native` 直接读取，`rdl` 不打印、不复制） |

路径为 `s3a://` 或 `s3n://` 的表，`plan` 和 `run` 都要加 `--allow-alternative-schemes`；`run` 会在目标 warehouse 上设 `allow-alternative-protocols: true`。Lakekeeper 只接受连同存储凭据一起提交的这项修改，所以 `rdl` 会重新提交 `deploy/.env` 中它自己的 RustFS 凭据，并且只对使用当前 RustFS 端点的 warehouse 这样做。

**换桶名和前缀。** 默认每个文件保持原来的桶名和 key。要迁到别的桶或前缀，给 `plan` 加 `--map-prefix SRC=DST`（可重复给出；按最长前缀匹配，并按路径分段，`s3://lake/wh` 不匹配 `s3://lake/wh2`）。`SRC` 可以是 `s3://`、`s3a://`、`s3n://` 或 `hdfs://`；`DST` 必须是 `s3://` 前缀。映射写进计划文件，`run`、`validate` 和 `status` 不需要再给参数。

```bash
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 \
  --map-prefix s3://lake/hms-warehouse=s3://lake2/migrated --out migrate-plan.json
```

```powershell
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 `
  --map-prefix s3://lake/hms-warehouse=s3://lake2/migrated --out migrate-plan.json
```

路径会变的表，计划中为 `action: rewrite`：metadata.json、manifest list、manifest 和 position delete 文件按新路径改写（注册前逐个读回，与源比对），数据文件、equality delete 文件和统计文件原样复制到新的 key。目标桶不是 `lake` 时，会同时建这个桶和同名的 Lakekeeper warehouse（查询时用 `RDL_WAREHOUSE=lake2 rdl sql ...`）。只要给了映射，表引用的每个路径都必须落在某个 `SRC` 之下，否则该表为 `blocked: unmapped-path`；要原样迁移这类表，可以再加一条恒等映射，例如 `--map-prefix s3://lake/other=s3://lake/other`。格式版本 3 的表、以及带被删行数据（`row` 列）的 position delete 文件不支持改写（`blocked: rewrite-unsupported:...`）。中断后可以续跑：改写生成的对象带 `x-amz-meta-rdl-migrate-source` 和 `x-amz-meta-rdl-migrate-table-uuid`，只有带本表标记的对象会被沿用；同一 key 上的其他对象使该表标为 `target-object-conflict`，绝不覆盖。`resync` 只改写新出现的 metadata、manifest list 和 manifest。

**HDFS 源。** HDFS 表必须通过 `--map-prefix` 映射到 `s3://` 目标前缀（不给映射时，`plan` 仍会读取 HDFS 元数据并将每张表分类为 `blocked: rewrite-required`）。仅从 HDFS 迁移时不需要 `--source-s3-endpoint` 和 S3 源凭据。Hadoop 配置（`core-site.xml` 与 `hdfs-site.xml`）按以下优先级加载：`--source-hdfs-conf-dir`、`HADOOP_CONF_DIR`、`HADOOP_HOME/etc/hadoop`；`--source-hdfs-conf-dir` 会写入计划文件供 `run` 和 `validate` 复用。

**bash**

```bash
export HADOOP_USER_NAME=hadoop
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-hdfs-conf-dir /etc/hadoop/conf \
  --map-prefix hdfs://ns1/warehouse=s3://lake/hdfs-migrated --out migrate-plan.json
rdl migrate run migrate-plan.json
rdl migrate validate migrate-plan.json
```

**PowerShell**

```powershell
$env:HADOOP_USER_NAME = 'hadoop'
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-hdfs-conf-dir C:\hadoop\conf `
  --map-prefix hdfs://ns1/warehouse=s3://lake/hdfs-migrated --out migrate-plan.json
rdl migrate run migrate-plan.json
rdl migrate validate migrate-plan.json
```

- **HA 配置：** 将集群的 `core-site.xml` 和 `hdfs-site.xml`（包含 `dfs.nameservices`、`dfs.ha.namenodes.<ns>`、`dfs.namenode.rpc-address.<ns>.*` 和 `dfs.client.failover.proxy.provider.<ns>`）放入 `--source-hdfs-conf-dir`（或 `HADOOP_CONF_DIR`），`hdfs-native` 会自动在多个 NameNode 之间故障切换。URI authority 按字面匹配：若同一张表混用了 `hdfs://ns1/warehouse/...` 和 `hdfs://nn1:8020/warehouse/...`，需要为两种写法分别给出 `--map-prefix`。
- **网络要求：** 运行 `rdl migrate` 的机器必须能直连 NameNode RPC 端口以及每个 DataNode 的数据传输端口。如果 DataNode 报告的是内网主机名而非可达 IP，请在 `hdfs-site.xml` 中设置 `dfs.client.use.datanode.hostname=true` 并确保主机名可解析。
- **开启 Kerberos 的集群（delegation token + `--tables-file`）：** `rdl` 不链接 GSSAPI 也不处理 keytab（见 [docs/MIGRATION.md](docs/MIGRATION.md) D10）。请在已有 `kinit` 的集群网关上用 `hdfs fetchdt` 获取 delegation token，将 `HADOOP_TOKEN_FILE_LOCATION` 指向该文件；当 HMS 要求 SASL GSSAPI 时，用 `--tables-file` 代替 `--hms-uri`。delegation token 有效期有限（通常 24 小时，最长 7 天）；大表迁移若中途过期，请重新执行 `hdfs fetchdt` 后继续 `rdl migrate run`（认证失败时 `rdl` 报 `source-unreadable:hdfs-auth` 且不重试）。

  **bash**

  ```bash
  # 在已完成 kinit 的集群网关上获取 token：
  hdfs fetchdt --renewer "$USER" /tmp/hdfs.token
  export HADOOP_TOKEN_FILE_LOCATION=/tmp/hdfs.token

  rdl migrate plan --tables-file tables.txt --source-hdfs-conf-dir /etc/hadoop/conf \
    --map-prefix hdfs://ns1/warehouse=s3://lake/hdfs-migrated --out migrate-plan.json
  rdl migrate run migrate-plan.json
  rdl migrate validate migrate-plan.json
  ```

  **PowerShell**

  ```powershell
  # 将集群网关上 `hdfs fetchdt` 生成的 /tmp/hdfs.token 拷贝到本机后设置环境变量：
  $env:HADOOP_TOKEN_FILE_LOCATION = 'C:\path\to\hdfs.token'

  rdl migrate plan --tables-file tables.txt --source-hdfs-conf-dir C:\hadoop\conf `
    --map-prefix hdfs://ns1/warehouse=s3://lake/hdfs-migrated --out migrate-plan.json
  rdl migrate run migrate-plan.json
  rdl migrate validate migrate-plan.json
  ```

  两种生成 `tables.txt`（每行 `db.table <metadata-location>`）的配方：

  1. **Spark SQL**（在集群网关上针对 HiveCatalog `hms` 执行）：

     ```bash
     spark-sql -S -e "SHOW TABLES IN mydb" | awk '{print "mydb."$2}' | while read -r tbl; do
       loc=$(spark-sql -S -e "SELECT file FROM hms.${tbl}.metadata_log_entries ORDER BY timestamp DESC LIMIT 1" | tail -n1)
       [ -n "$loc" ] && echo "${tbl} ${loc}"
     done > tables.txt
     ```

  2. **直接查 HMS 后端库 SQL**（在 PostgreSQL / MySQL 中关联 `DBS`、`TBLS`、`TABLE_PARAMS`）：

     ```sql
     SELECT d."NAME" || '.' || t."TBL_NAME" || ' ' || p."PARAM_VALUE"
     FROM "TBLS" t
     JOIN "DBS" d ON t."DB_ID" = d."DB_ID"
     JOIN "TABLE_PARAMS" tp ON t."TBL_ID" = tp."TBL_ID"
       AND LOWER(tp."PARAM_KEY") = 'table_type' AND UPPER(tp."PARAM_VALUE") = 'ICEBERG'
     JOIN "TABLE_PARAMS" p ON t."TBL_ID" = p."TBL_ID"
       AND p."PARAM_KEY" = 'metadata_location'
     ORDER BY d."NAME", t."TBL_NAME";
     ```

**切换流程**（第 8 步之前源端照常服务；把主机名换成你的）：

1. 启动 rustdatalake（不需要 `--seed`）。
2. 准备源端访问：S3 源设置源凭据环境变量；HDFS 源准备 `core-site.xml` / `hdfs-site.xml`（开启 Kerberos 的集群先在网关执行 `hdfs fetchdt` 并准备 `--tables-file`）。
3. 生成计划：审阅非 Iceberg 表清单、每个 `blocked` 原因以及路径映射（HDFS 源必须给 `--map-prefix`）。`plan` 对两侧都只读。
4. 复制并注册。源端可以照常运行，大部分数据在这一步复制。
5. 停止源端所有写入（Spark 作业、流作业、维护任务）。
6. 再执行一次 plan 和 run：只复制新增文件，表以 `resync` 前移。如果 HDFS delegation token 已过期，先重新获取。
7. 校验（`--level metadata|count|sample`，默认 `sample`；`--queries FILE.sql` 可重复给出），并查看每张表的状态。
8. 把读写切到 rustdatalake。源端数据保留到你决定删除为止；`rdl migrate` 从不删除源数据。

**bash**

```bash
# 1
rdl up
# 2
export RDL_MIGRATE_SOURCE_ACCESS_KEY_ID='<source access key>'
export RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY='<source secret key>'
# 3
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 --out migrate-plan.json
# 4
rdl migrate run migrate-plan.json
# 5：停止源端所有写入
# 6
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 --out migrate-plan.json
rdl migrate run migrate-plan.json
# 7
rdl migrate validate migrate-plan.json --queries my-check.sql
rdl migrate status migrate-plan.json
```

**PowerShell**

```powershell
# 1
rdl up
# 2
$env:RDL_MIGRATE_SOURCE_ACCESS_KEY_ID = '<source access key>'
$env:RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY = '<source secret key>'
# 3
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 --out migrate-plan.json
# 4
rdl migrate run migrate-plan.json
# 5：停止源端所有写入
# 6
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 --out migrate-plan.json
rdl migrate run migrate-plan.json
# 7
rdl migrate validate migrate-plan.json --queries my-check.sql
rdl migrate status migrate-plan.json
```

`run` 把进度追加到 `migrate-plan.json.journal.jsonl`；`validate` 写出 `migrate-plan.json.validation.json`。metastore 要求 Kerberos 时，用 `--tables-file` 代替 `--hms-uri`（[docs/MIGRATION.md](docs/MIGRATION.md) D2、D10）。回退：第 8 步之前源端未被改动，随时可以退回原栈；第 8 步之后，rustdatalake 上的新提交不会回写到源端。

**退出码：**

| 命令 | `0` | `1` | `2` |
| --- | --- | --- | --- |
| `rdl migrate plan` | 计划已写出 | 出错 | 加了 `--fail-on-skipped` 且有非 Iceberg 表或视图 |
| `rdl migrate run` | 所有 `ready` / `resync` 表都已完成 | 出错，或某个改写文件没有通过读回检查（该表为 `failed`，不注册） | 部分表为 `blocked`、`stale` 或 `diverged`，其余已完成 |
| `rdl migrate validate` | 所有已迁移的表和查询都一致 | 有任何不一致或读取失败，或出错 | — |
| `rdl migrate status` | 已输出状态（只读） | 出错 | — |

## 连接外部 Iceberg catalog

默认情况下（`RDL_CATALOG_KIND=local`），`rdl` 沿用本地 RustFS + Lakekeeper 栈。设置 `RDL_CATALOG_KIND=rest` 后，可以用 `rdl sql`（含 `INSERT INTO`）、`rdl seed` 和 `rdl status` 连接任意标准 Iceberg REST catalog。在 `rest` 模式下，本地栈命令（`rdl up`、`rdl down`、`rdl init`、`rdl compact`）会直接报错“该命令只用于本地栈”，不会启动或操作任何本地容器。

### 配置变量

| 变量 | 取值 / 格式 | 说明 |
| --- | --- | --- |
| `RDL_CATALOG_KIND` | `local`（默认）或 `rest` | `local` 保持现有 Lakekeeper + RustFS 行为完全不变 |
| `RDL_CATALOG_URI` | `http(s)://...` | `rest` 模式必填；REST catalog 根地址（不会自动拼接 `/catalog`） |
| `RDL_WAREHOUSE` | 字符串（默认 `lake`） | 传给 REST catalog 的 warehouse / catalog 名称 |
| `RDL_NAMESPACE` | 字符串（默认 `demo`） | `rdl sql`、`rdl seed`、`rdl status` 的默认命名空间 |
| `RDL_CATALOG_AUTH` | `none`（默认）、`token`、`oauth2` | `rest` 模式下的认证方式 |
| `RDL_CATALOG_TOKEN` | 字符串 | `RDL_CATALOG_AUTH=token` 时使用的固定 Bearer Token |
| `RDL_CATALOG_CREDENTIAL` | `client_id:client_secret` | `RDL_CATALOG_AUTH=oauth2` 时使用的客户端凭据 |
| `RDL_CATALOG_OAUTH2_URI` | `http(s)://...` | 可选 OAuth2 token 端点；不设时默认 `<RDL_CATALOG_URI>/v1/oauth/tokens` |
| `RDL_CATALOG_SCOPE` | 字符串（默认 `catalog`） | 可选 OAuth2 scope（Polaris / Snowflake Open Catalog 通常为 `PRINCIPAL_ROLE:ALL` 等） |
| `RDL_CATALOG_HEADER_<NAME>` | 字符串 | 作为 `header.<name>` 传给 REST 客户端。转换规则：双下划线 `__` 转义为字面量 `_`，单个 `_` 转为 `-`，ASCII 字母统一小写（如 `RDL_CATALOG_HEADER_POLARIS_REALM=POLARIS` -> `polaris-realm`）。请通过 `RDL_CATALOG_ACCESS_DELEGATION` 控制 `X-Iceberg-Access-Delegation`，不要手动设置该请求头 |
| `RDL_CATALOG_ACCESS_DELEGATION` | `vended-credentials`（默认）、`none` | `vended-credentials` 发送 `X-Iceberg-Access-Delegation: vended-credentials` 请求凭据下发；`none` 不发送该头，改用本机存储凭据 |

所有凭据（`RDL_CATALOG_TOKEN`、`RDL_CATALOG_CREDENTIAL`、自定义请求头值和存储密钥）均会在 `Debug` 输出、日志、错误信息和 `rdl status` 中脱敏，不会外泄。

### 存储选择与凭据来源

`rest` 模式下不会改写存储地址，也不强制 path-style 或固定 region；直接沿用 catalog 返回的表属性，并按表的 location URI 自动选择 OpenDAL 存储后端：

- **S3（`s3://`、`s3a://`）：** 优先使用 catalog 下发的凭据（`s3.access-key-id`、`s3.secret-access-key`、`s3.session-token`）；未下发时使用 AWS 标准凭据链（`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、`AWS_SESSION_TOKEN`、`AWS_REGION` / `AWS_DEFAULT_REGION`、`AWS_ENDPOINT_URL`、`AWS_PROFILE` / `~/.aws/credentials`、Web Identity 以及 ECS/EC2 实例元数据）。
- **ADLS Gen2（`abfss://`、`abfs://`、`wasbs://`、`wasb://`）：** 优先使用 catalog 返回的 `adls.*` 属性（`adls.account-name`、`adls.account-key`、`adls.sas-token` 或服务主体 `adls.tenant-id`/`adls.client-id`/`adls.client-secret`）；未提供时使用 OpenDAL 的 Azure 默认凭据链（`AZURE_STORAGE_ACCOUNT_NAME` + `AZURE_STORAGE_ACCOUNT_KEY`、`AZURE_STORAGE_SAS_TOKEN`、`AZURE_STORAGE_BEARER_TOKEN`、Azure CLI `az login`、服务主体 `AZURE_TENANT_ID`/`AZURE_CLIENT_ID`/`AZURE_CLIENT_SECRET` 或 `AZURE_CLIENT_CERTIFICATE_PATH`、Azure Pipelines / Workload Identity、Azure VM 托管身份）。
- **GCS（`gs://`、`gcs://`）：** 优先使用 catalog 返回的 `gcs.*` 属性（`gcs.oauth2.token`、`gcs.credentials-json`）；未提供时使用 OpenDAL 的 Google Cloud 默认凭据链（`GOOGLE_APPLICATION_CREDENTIALS`、`gcloud auth application-default login` 生成的 ADC 文件、GCE VM 元数据服务）。

### 连接示例

#### 本地 Apache Polaris（已通过 `it_catalog_rest` 验证）

使用 `deploy/compose.polaris.yaml` 启动测试栈并建好 catalog 后，以 OAuth2 连接：

```bash
export RDL_CATALOG_KIND=rest
export RDL_CATALOG_URI="http://127.0.0.1:18181/api/catalog"
export RDL_WAREHOUSE="polaris_wh"
export RDL_NAMESPACE="demo"
export RDL_CATALOG_AUTH=oauth2
export RDL_CATALOG_CREDENTIAL="<client_id>:<client_secret>"
export RDL_CATALOG_SCOPE="PRINCIPAL_ROLE:ALL"
export RDL_CATALOG_HEADER_POLARIS_REALM="POLARIS"
# 本地 S3 兼容存储无 STS 时，设 none 并通过 AWS_* 提供存储密钥：
export RDL_CATALOG_ACCESS_DELEGATION=none
export AWS_ACCESS_KEY_ID="<s3_access_key>"
export AWS_SECRET_ACCESS_KEY="<s3_secret_key>"
export AWS_REGION="us-east-1"
export AWS_ENDPOINT_URL="http://127.0.0.1:19000"

rdl status
rdl seed tpch-sf0.1
rdl sql -e "SELECT count(*) FROM demo.lineitem"
```

#### Databricks Unity Catalog（未在真实账号上验证，T40 验证）

```bash
export RDL_CATALOG_KIND=rest
export RDL_CATALOG_URI="https://<workspace-host>/api/2.1/unity-catalog/iceberg-rest"
export RDL_WAREHOUSE="<unity_catalog_name>"
export RDL_NAMESPACE="<schema_name>"
# 方式一：个人访问令牌（PAT）
export RDL_CATALOG_AUTH=token
export RDL_CATALOG_TOKEN="<databricks_pat>"
# 方式二：OAuth2 服务主体（替换上面的 AUTH/TOKEN）
# export RDL_CATALOG_AUTH=oauth2
# export RDL_CATALOG_CREDENTIAL="<client_id>:<client_secret>"
# export RDL_CATALOG_OAUTH2_URI="https://<workspace-host>/oidc/v1/token"
# export RDL_CATALOG_SCOPE="all-apis"

rdl status
rdl sql -e "SHOW TABLES"
```

#### Snowflake Open Catalog 与 Horizon（未在真实账号上验证，T40 验证）

```bash
# Snowflake Open Catalog（基于 Polaris）
export RDL_CATALOG_KIND=rest
export RDL_CATALOG_URI="https://<account-identifier>.snowflakecomputing.com/polaris/api/catalog"
export RDL_WAREHOUSE="<catalog_name>"
export RDL_NAMESPACE="<namespace>"
export RDL_CATALOG_AUTH=oauth2
export RDL_CATALOG_CREDENTIAL="<client_id>:<client_secret>"
export RDL_CATALOG_SCOPE="PRINCIPAL_ROLE:<role_name>"

# Snowflake Horizon Iceberg REST
# export RDL_CATALOG_URI="https://<account-identifier>.snowflakecomputing.com/polaris/api/catalog"
# export RDL_WAREHOUSE="<database_name>"
# export RDL_CATALOG_AUTH=token
# export RDL_CATALOG_TOKEN="<programmatic_access_token_or_oauth_token>"

rdl status
rdl sql -e "SHOW TABLES"
```

### 已知不支持（外部 catalog）

- **AWS SigV4 签名（`glue`、`s3tables`）：** `iceberg-catalog-rest 0.11.0` 未包含 SigV4 认证，目前无法连接 AWS Glue Data Catalog 和 AWS S3 Tables 的 REST 端点（上游跟踪见 [apache/iceberg-rust#1236](https://github.com/apache/iceberg-rust/issues/1236)、[#3092](https://github.com/apache/iceberg-rust/pull/3092)、[#2660](https://github.com/apache/iceberg-rust/pull/2660)，方案评估见 [docs/reports/T39.md](docs/reports/T39.md)）。
- **S3 远程签名（`s3.remote-signing-enabled=true`）：** `iceberg-rust 0.11.0` 不支持远程签名，`rdl` 会明确报错“不支持远程签名”，不会静默回退。
- **ADLS Gen2（`abfss://`）模拟器端到端验证：** 已启用 `opendal-azdls` 并通过路径选择单元测试，但 Azurite 对 ADLS Gen2 DFS 接口支持不完整，真实 Azure 读写留待 T40 验证。

## 已知限制

- **仅限开发环境（鉴权已关闭）：** 默认不启用服务鉴权，宿主机端口仅绑定 `127.0.0.1`，随机凭据写入 `deploy/.env`。高可用、多租户、Kerberos、Hadoop API 兼容与 Helm/K8s 不在 v1 目标范围内（[docs/DESIGN.md](docs/DESIGN.md)、[docs/reports/T05.md](docs/reports/T05.md)）。
- **Arroyo 推迟到 v1.1：** Arroyo `v0.16.0` 的 Iceberg sink 缺少 `s3.session-token` 映射且静态凭据与 STS 临时凭据合并冲突，无法写入启用 STS 的 Lakekeeper；`rdl up --stream arroyo` 与 `--stream both` 会以退出码 `2` 立即失败（[docs/reports/T10.md](docs/reports/T10.md)、[ArroyoSystems/arroyo#1244](https://github.com/ArroyoSystems/arroyo/issues/1244)）。
- **RustFS 范围读性能问题（上游已修复、待发版）：** RustFS `1.0.7` 因将 `purge_delay` 设为 `0`，页缓存命中的 1–4 MiB range GET 内核态 CPU 为 MinIO 的 `2.4×–3.25×`，导致 R 栈比 M 栈慢 `1.22×–1.38×`（[results/README.md](results/README.md)、[docs/reports/T20.md](docs/reports/T20.md)、[docs/reports/T23.md](docs/reports/T23.md)、[docs/reports/T24.md](docs/reports/T24.md)、[rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059)）。上游已在 [rustfs/rustfs#10124](https://github.com/rustfs/rustfs/pull/10124) 修复，待 RustFS 发布新版本后复测。
- **J 栈默认配置在 SF10 上内存不足（OOM）：** Spark 默认 1 GB 驱动堆在 SF10 下出现 `OutOfMemoryError`（主运行 `14` 次失败、复跑 `20` 次失败）；`j/tuned` 在两轮运行中均通过 `132/0/0`（[results/README.md](results/README.md)）。
- **`rdl sql` 会话内不自动刷新外部新建表：** 上游 `IcebergCatalogProvider`（`iceberg-datafusion 0.11.0`）仅在会话建立时枚举表，外部新建的表需重开 `rdl sql` 会话读取（[docs/reports/T06.md](docs/reports/T06.md)、[apache/datafusion-iceberg#166](https://github.com/apache/datafusion-iceberg/pull/166)）。
- **并行扫描回退与禁用页索引行选择：** `ParallelIcebergScanExec` 遇到 delete file、非 Parquet 格式、嵌套类型或需按 field id 映射的 schema 演化时自动回退至上游 `IcebergTableScan`，并保持禁用 `with_row_selection_enabled` 以规避 `iceberg 0.11.0` 的 0 行错误结果缺陷（[docs/reports/T18.md](docs/reports/T18.md)、[docs/reports/T21.md](docs/reports/T21.md)，上游 `main` 已于 [apache/iceberg-rust#3314](https://github.com/apache/iceberg-rust/pull/3314) 修复）。
- **基准覆盖范围与 GCP 脚本验证范围：** 已发布基准仅覆盖单机、只读 TPC-H SF1 与 SF10 查询；R/M 的 DataFusion 容器使用 `--network host`，Spark 使用 Compose 桥接网络（[results/README.md](results/README.md)）。`deploy/gcp/` 下的自动建删脚本仅通过 `--dry-run` 验证，两轮云上正式运行均在手动创建的 `c3-standard-8` 虚拟机上完成（[docs/reports/T16.md](docs/reports/T16.md)）。

## 基准复现

运行 `rdl bench` 需要带 Docker 与 cgroup v2 的 Linux 环境（`rdl bench report` 与 `rdl bench backfill-image-sizes` 可在 Windows/macOS 上离线运行）。

**bash**

```bash
# 本机运行全部对照栈（SF1，4 CPU / 12 GiB cgroup 限额）
rdl bench all --profile local

# 云上完整配置（SF1 + SF10，8 CPU / 28 GiB cgroup 限额）
rdl bench all --profile cloud --seed 20261206

# 生成 SVG 图表、汇总 README 与复现性对比表
rdl bench report results/cloud/gcp-manual-20261206 --compare results/cloud/20261207t000351z-repeat --output results
```

**PowerShell**（Windows 离线重新生成报告与图表）

```powershell
# 基于已归档结果重新生成 SVG 图表、汇总 README 与复现性对比表
rdl bench report results/cloud/gcp-manual-20261206 --compare results/cloud/20261207t000351z-repeat --output results
```

完整复现步骤、精确 commit 与固定镜像 digest 见 [results/README.md](results/README.md)；对照栈说明、云上运行脚本与指标口径见 [docs/DESIGN.md](docs/DESIGN.md)、[bench/stacks/README.md](bench/stacks/README.md)、[deploy/gcp/README.md](deploy/gcp/README.md)、[docs/reports/T16.md](docs/reports/T16.md)、[docs/reports/T17.md](docs/reports/T17.md) 与 [docs/reports/T22.md](docs/reports/T22.md)。

## 上游贡献

开发期间已公开提交的上游 issue、PR 与评论（跟踪记录见 [docs/upstream/README.md](docs/upstream/README.md) 与 [docs/PLAN.md](docs/PLAN.md)）：

| 上游仓库 | Issue / 评论 | 问题摘要 | 状态 |
| --- | --- | --- | --- |
| `rustfs/rustfs` | [#10309](https://github.com/rustfs/rustfs/pull/10309) | PR：会话策略接受标准六段式 KMS 密钥 ARN，并禁止存储桶策略中的 KMS 资源授予 S3 访问 | 已合并（2026-12-12） |
| `ArroyoSystems/arroyo` | [#1247](https://github.com/ArroyoSystems/arroyo/pull/1247) | PR：Iceberg sink 的 path-style 读取与固定密钥下的 STS token 处理（修复 #1244） | 已提交（2026-12-10），等待审查 |
| `risingwavelabs/risingwave` | [讨论 #28407](https://github.com/orgs/risingwavelabs/discussions/28407) | 在 2 核预算下与 Flink、Spark 对比的实时反欺诈与反洗钱基准，并向官方请教 | 已发布（2026-12-13） |
| `rustfs/rustfs` | [#10059](https://github.com/rustfs/rustfs/issues/10059) | 页缓存命中的 1–4 MiB range GET 内核态 CPU 为 MinIO 的 2.4×–3.25×、TTFB 约 2.3×，并附 T23 mimalloc `purge_delay` A/B 数据 | 已提交（2026-12-07；跟进评论 2026-12-08）；上游已在 [#10124](https://github.com/rustfs/rustfs/pull/10124) 修复，TTFB 跟进见 [#10126](https://github.com/rustfs/rustfs/pull/10126) |
| `apache/iceberg-rust` | [#3847](https://github.com/apache/iceberg-rust/issues/3847) | `ArrowReader` 无条件启用 Parquet `RowFilter`（每个行组 S3 range GET 翻倍）且缺少 Parquet footer 缓存 | 已提交（2026-12-07） |
| `apache/iceberg-rust` | [#3868](https://github.com/apache/iceberg-rust/pull/3868) | PR：新增可选的 `ArrowReaderOptions::row_filter_enabled`，自行再过滤的调用方可省掉每个行组的第二次 range GET（#3847 的一部分） | 已提交 PR（2026-12-09），待评审 |
| `ArroyoSystems/arroyo` | [#1244](https://github.com/ArroyoSystems/arroyo/issues/1244) | `v0.16.0` Iceberg sink 缺少 `s3.session-token` 映射，以及 `our_config.remove("s3.path-style-access")` 与 STS 凭据冲突 | 已提交（2026-12-07） |
| `rustfs/rustfs` | [#10124 评论](https://github.com/rustfs/rustfs/pull/10124#issuecomment-7497476549) | 为 purge_delay 修复补充 x86_64 原生 release 构建的 A/B：每次 `4 MiB` range GET 缺页 4,105 → 0–1，内核态 CPU 约降 75%，空闲内存比立即回收高 3–4 MiB | 已评论（2026-12-08）；PR 已合并 |
| `apache/iceberg-rust` | [#3784 评论](https://github.com/apache/iceberg-rust/pull/3784#issuecomment-7467597776) | 补充复现支持：`RestCatalog::update_table` 返回的 `Table` 丢失 `s3.endpoint` | 已评论（2026-12-07） |
| `apache/datafusion-iceberg` | [#166 评论](https://github.com/apache/datafusion-iceberg/pull/166#issuecomment-7467598208) | 补充复现支持：`IcebergCatalogProvider` 在已打开会话中看不到外部新建的表 | 已评论（2026-12-07） |

## 文档与许可

- 设计摘要：[docs/DESIGN.md](docs/DESIGN.md)
- 开发规划与进度：[docs/PLAN.md](docs/PLAN.md)
- 云上基准报告：[results/README.md](results/README.md)
- 更新日志：[CHANGELOG.md](CHANGELOG.md)
- 上游问题跟踪：[docs/upstream/README.md](docs/upstream/README.md)
- 代理开发须知：[AGENTS.md](AGENTS.md)
- 许可证：Apache-2.0（见 [LICENSE](LICENSE)）
