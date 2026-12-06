# RustDataLake

零 JVM 的湖仓一键脚手架：一条命令（`rdl up`）拉起 RustFS + Lakekeeper + DataFusion + RisingWave + iceberg-compaction，自动完成初始化、流写入、小文件合并与 TPC-H 灌数，并提供可复现的基准框架（对照 MinIO + Hive Metastore + Spark）。

A zero-JVM lakehouse in a box: one command brings up RustFS, Lakekeeper, DataFusion, RisingWave, and iceberg-compaction, initializes the warehouse, seeds TPC-H sample data, and runs SQL queries.

> **安全提示：** 本栈默认**鉴权已关闭，仅限开发环境使用**。所有宿主机暴露端口均绑定 `127.0.0.1`，首次启动时自动生成随机凭据写入 `deploy/.env`（已加入 `.gitignore`），请勿暴露到公网或用于生产环境。

## 组件列表

| 组件 | 角色 | 宿主机端口（仅 `127.0.0.1`） | 状态 |
| --- | --- | --- | --- |
| RustFS | S3 兼容对象存储（`lake`、`stream-state` 桶） | `9000` API、`9001` 控制台 | 常驻 |
| Postgres 16 | Lakekeeper 与 RisingWave meta 元数据库 | `5432` | 常驻 |
| Lakekeeper | Iceberg REST Catalog（启用 STS 临时凭据） | `8181` | 常驻 |
| `rdl sql`（DataFusion） | 内嵌在 CLI 的批查询引擎与 SQL 终端 | 无 | 内置 |
| RisingWave | 流处理写入 `demo.orders_rw` | `4566` | `--stream risingwave` |
| `iceberg-compaction` | 独立小文件合并守护进程与 `rdl compact` | 无 | `--compaction` |
| Arroyo | 流处理写入 `demo.orders_arroyo` | `5115` | **推迟到 v1.1**，见 [docs/reports/T10.md](docs/reports/T10.md) |

说明：执行 `rdl up --stream arroyo` 或 `rdl up --stream both` 会立即以退出码 `2` 失败并提示 Arroyo 推迟到 v1.1，不会启动任何容器。

## 前置条件

- **Docker**（含 Compose v2 插件，支持 `docker compose version`）
- **16 GB 内存**（建议预留足够磁盘空间用于容器镜像与 TPC-H 数据）
- **Rust 工具链**（由根目录 [`rust-toolchain.toml`](rust-toolchain.toml) 自动锁定版本）

> 提示：首次启用 `--compaction` 时会本地构建 `rdl-compactor:local` 镜像（冷构建时间较长，约 15–46 分钟，取决于 CPU 核数）；构建完成后镜像保留在本机，后续启动秒级复用。

## 快速开始

### 1. 安装 CLI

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

在仓库根目录执行完整命令（拉起常驻栈 + RisingWave 流写入 + compaction 守护进程 + 灌入 TPC-H SF1 + 自动执行冒烟检查并在全部通过后打印“就绪”）：

**bash**

```bash
rdl up --stream risingwave --compaction --seed tpch-sf1
```

**PowerShell**

```powershell
rdl up --stream risingwave --compaction --seed tpch-sf1
```

若想先快速体验（跳过 `compactor` 镜像冷构建、使用更小的 SF0.1 数据集），可执行：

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

## 文档与许可

- 设计摘要：[docs/DESIGN.md](docs/DESIGN.md)
- 开发规划与进度：[docs/PLAN.md](docs/PLAN.md)
- 代理开发须知：[AGENTS.md](AGENTS.md)
- 许可证：Apache-2.0（见 [LICENSE](LICENSE)）
