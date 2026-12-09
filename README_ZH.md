# RustDataLake

[English](README.md) | 中文

零 JVM 的湖仓一键脚手架：由单个 Rust CLI（`rustdatalake` / `rdl`）一条命令拉起 RustFS（对象存储）+ Lakekeeper（Iceberg REST catalog）+ DataFusion（批查询）+ RisingWave（流写入）+ `iceberg-compaction`（小文件合并），自动完成仓库初始化与 TPC-H 灌数，并提供对照 MinIO + Hive Metastore + Spark 的可复现基准套件。

> **安全提示：** 本栈默认**鉴权已关闭，仅限开发环境使用**。所有宿主机暴露端口均绑定 `127.0.0.1`，首次启动时自动生成随机凭据写入 `deploy/.env`（已加入 `.gitignore`），请勿暴露到公网或用于生产环境。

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

来自 [results/README.md](results/README.md) 的关键说明：

- **R 栈比 M 栈慢 `1.22×–1.38×`：** 按热轮总中位数，R 栈（RustFS `1.0.7`）在 SF1 上比 M 栈（MinIO）慢 `1.32×`（主运行）/ `1.22×`（复跑）（`6.06 s` vs `4.59 s`；`6.08 s` vs `4.97 s`），在 SF10 上慢 `1.37×`（主运行）/ `1.38×`（复跑）（`68.65 s` vs `50.23 s`；`68.30 s` vs `49.39 s`）。经调查（[docs/reports/T20.md](docs/reports/T20.md)、[docs/reports/T23.md](docs/reports/T23.md)、[docs/reports/T24.md](docs/reports/T24.md)），页缓存命中的 1–4 MiB range GET 内核态 CPU 偏高 `2.4×–3.25×` 的主因是 RustFS 在 Linux 上将 mimalloc `purge_delay` 强制设为 `0`，详见 [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059)。上游已在 [rustfs/rustfs#10124](https://github.com/rustfs/rustfs/pull/10124) 修复，待 RustFS 发版后复测。
- **SF10 峰值内存三套完成栈接近（`~13.7–14.1 GiB`）：** SF10 下 R 栈（`13.76 GiB`）、M 栈（`14.11 GiB`）与 `j/tuned`（`13.67 GiB`）峰值内存中位数接近；R 栈的内存优势主要体现在 SF1 峰值（`1,083.8 MiB` 对 `j/tuned` 的 `9,443.6 MiB`）和空闲内存（SF1 `487.3 MiB` 对 `1,082.0 MiB`；SF10 `3,117.0 MiB` 对 `3,738.0 MiB`）。
- **制品体积口径：** 容器镜像体积采用 `linux/amd64` OCI/Docker manifest 压缩下载体积（栈内按 blob digest 去重；J 栈为 4 个固定基础镜像加 3 个固定 Maven JAR）。R 栈和 M 栈的总制品体积额外计入了未压缩的 `203.8 MiB` 宿主机 `rdl` release 二进制，口径对 R 和 M 偏保守（[docs/reports/T22.md](docs/reports/T22.md)）。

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
tar -xzf rustdatalake-1.0.0-x86_64-unknown-linux-gnu.tar.gz
cd rustdatalake-1.0.0
```

**PowerShell**

```powershell
$archive = "rustdatalake-1.0.0-x86_64-pc-windows-msvc.zip"
$expected = (Select-String -Path SHA256SUMS -Pattern ([regex]::Escape($archive))).Line.Split()[0]
$actual = (Get-FileHash -Algorithm SHA256 $archive).Hash.ToLowerInvariant()
if ($actual -ne $expected.ToLowerInvariant()) { throw "Checksum mismatch: $actual != $expected" }
Expand-Archive -Path $archive -DestinationPath .
Set-Location rustdatalake-1.0.0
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

`rdl migrate` 把注册在 Hive Metastore（HMS）、存放在 S3 兼容存储（MinIO 或任意 S3 端点）上的 Iceberg 表迁到 rustdatalake：按相同的桶名和 key 把表引用的全部文件复制到 RustFS，在 Lakekeeper 中注册并保持快照历史不变，然后校验结果。它从不写源端的 metastore 和存储。设计见 [docs/MIGRATION.md](docs/MIGRATION.md)。

**不迁移的内容：** 非 Iceberg 的 Hive 表（Parquet/ORC/文本表）、Hive 视图和 Iceberg 视图。`rdl migrate plan` 会逐个列出并说明原因，对表还会提示如何先转成 Iceberg 表；全部 blocked 原因见 [docs/MIGRATION.md](docs/MIGRATION.md)。HDFS 源将在后续版本提供（coming in a later release）。

**源凭据**只从环境变量读取，不接受命令行参数，也不会写进计划文件和日志：

| 环境变量 | 含义 |
| --- | --- |
| `RDL_MIGRATE_SOURCE_ACCESS_KEY_ID` | 源 S3 access key（必填） |
| `RDL_MIGRATE_SOURCE_SECRET_ACCESS_KEY` | 源 S3 secret key（必填） |
| `RDL_MIGRATE_SOURCE_SESSION_TOKEN` | 源 S3 session token（可选） |

路径为 `s3a://` 或 `s3n://` 的表，`plan` 和 `run` 都要加 `--allow-alternative-schemes`；`run` 会在目标 warehouse 上设 `allow-alternative-protocols: true`。Lakekeeper 只接受连同存储凭据一起提交的这项修改，所以 `rdl` 会重新提交 `deploy/.env` 中它自己的 RustFS 凭据，并且只对使用当前 RustFS 端点的 warehouse 这样做。

**换桶名和前缀。** 默认每个文件保持原来的桶名和 key。要迁到别的桶或前缀，给 `plan` 加 `--map-prefix SRC=DST`（可重复给出；按最长前缀匹配，并按路径分段，`s3://lake/wh` 不匹配 `s3://lake/wh2`）。`SRC` 可以是 `s3://`、`s3a://` 或 `s3n://`（`hdfs://` 能解析，但暂时读不了）；`DST` 必须是 `s3://` 前缀。映射写进计划文件，`run`、`validate` 和 `status` 不需要再给参数。

```bash
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 \
  --map-prefix s3://lake/hms-warehouse=s3://lake2/migrated --out migrate-plan.json
```

```powershell
rdl migrate plan --hms-uri thrift://hms-host:9083 --source-s3-endpoint http://minio-host:9000 `
  --map-prefix s3://lake/hms-warehouse=s3://lake2/migrated --out migrate-plan.json
```

路径会变的表，计划中为 `action: rewrite`：metadata.json、manifest list、manifest 和 position delete 文件按新路径改写（注册前逐个读回，与源比对），数据文件、equality delete 文件和统计文件原样复制到新的 key。目标桶不是 `lake` 时，会同时建这个桶和同名的 Lakekeeper warehouse（查询时用 `RDL_WAREHOUSE=lake2 rdl sql ...`）。只要给了映射，表引用的每个路径都必须落在某个 `SRC` 之下，否则该表为 `blocked: unmapped-path`；要原样迁移这类表，可以再加一条恒等映射，例如 `--map-prefix s3://lake/other=s3://lake/other`。格式版本 3 的表、以及带被删行数据（`row` 列）的 position delete 文件不支持改写（`blocked: rewrite-unsupported:...`）。中断后可以续跑：改写生成的对象带 `x-amz-meta-rdl-migrate-source` 和 `x-amz-meta-rdl-migrate-table-uuid`，只有带本表标记的对象会被沿用；同一 key 上的其他对象使该表标为 `target-object-conflict`，绝不覆盖。`resync` 只改写新出现的 metadata、manifest list 和 manifest。

**切换流程**（第 8 步之前源端照常服务；把主机名换成你的）：

1. 启动 rustdatalake（不需要 `--seed`）。
2. 提供源凭据。
3. 生成计划：审阅非 Iceberg 表清单和每个 `blocked` 原因。`plan` 对两侧都只读。
4. 复制并注册。源端可以照常运行，大部分数据在这一步复制。
5. 停止源端所有写入（Spark 作业、流作业、维护任务）。
6. 再执行一次 plan 和 run：只复制新增文件，表以 `resync` 前移。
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

v1.0 开发期间已公开提交的上游 issue 与评论（跟踪记录见 [docs/upstream/README.md](docs/upstream/README.md) 与 [docs/PLAN.md](docs/PLAN.md)）：

| 上游仓库 | Issue / 评论 | 问题摘要 | 状态 |
| --- | --- | --- | --- |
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
