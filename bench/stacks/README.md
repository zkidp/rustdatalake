# 基准对照栈（Stack M 与 Stack J）

本目录包含用于与全 Rust 栈（Stack R，`deploy/compose.yaml`）进行公平消融与基线对比的两套对照栈：

| 栈 | 位置 | 对象存储 | Catalog | 查询引擎 | 宿主机端口（全部仅绑定 `127.0.0.1`） |
| --- | --- | --- | --- | --- | --- |
| **R（全 Rust）** | `deploy/compose.yaml` | RustFS `1.0.7` | Lakekeeper `v0.15.1` | DataFusion (`rdl sql`) | S3 `9000`、控制台 `9001`、Lakekeeper `8181` |
| **M（消融）** | `bench/stacks/m/` | MinIO `RELEASE.2026-11-23` | Lakekeeper `v0.15.1` | DataFusion (`rdl sql`) | S3 `19000`、控制台 `19001`、Lakekeeper `18181` |
| **J（JVM 基线）** | `bench/stacks/j/` | MinIO `RELEASE.2026-11-23` | Hive Metastore `3.1.3` | Spark `4.1.4` SQL + Iceberg `1.12.0` | S3 `29000`、控制台 `29001`、HMS Thrift `29083`、Spark UI `24040`（灌数临时 Lakekeeper `28181`） |

三套栈的宿主机端口和 Compose 网络完全隔离，可依次启动互不干扰。三套栈均使用 `postgres:16` 作为元数据库且不向宿主机暴露 `5432` 端口。

---

## 数据一致性方案（逐字节同一份数据文件）

为了确保三套栈读取的 TPC-H Iceberg Parquet 数据文件完全一致，所有表均由同一个 Rust 写入程序 `rdl_loader::write_tpch`（CLI：`rdl seed tpch-sf1`）生成：

- **Stack R / Stack M**：直接将 `RDL_S3_ENDPOINT` 与 `RDL_LAKEKEEPER_URL` 指向对应栈的 S3 和 Lakekeeper，执行 `rdl seed tpch-sf1` 写入 8 张 TPC-H Iceberg 表。
- **Stack J（HMS Catalog）**：由于 `iceberg-rust` / `rdl-loader` 当前仅支持 Iceberg REST Catalog 而非 Hive Metastore Thrift，本栈采用 **Lakekeeper 临时写入 + Spark `register_table` 注册** 方案：
  1. 灌数阶段通过 `docker compose --profile seed up -d lakekeeper` 启动临时 Lakekeeper，共用 Stack J 自身的 `minio` 与 `postgres`；
  2. 用同一个 `rdl seed tpch-sf1` 将 8 张表写入 Stack J 的 MinIO 桶 `lake`；
  3. 从临时 Lakekeeper 读取每张表的 `metadata-location`（`s3://lake/<uuid>/metadata/00001-....gz.metadata.json`）；
  4. **立即停止并移除临时 Lakekeeper 容器**，确保基准采集期间 Stack J 中仅有 MinIO + Postgres + Hive Metastore + Spark；
  5. 在 Spark 4.1 中执行 `CALL hms.system.register_table(table => 'demo.<table>', metadata_file => '<metadata-location>')`，将同一份 `metadata.json` 与 Parquet 文件注册进 Hive Metastore `3.1.3`。

---

## MinIO 镜像长期保存（需开发者本人执行）

`versions.lock` 当前引用 Chainguard 公开构建的原生 MinIO 镜像（`cgr.dev/chainguard/minio@sha256:33c0bd052ced5ed23feb802e08c43dc241129ceeccec4182be87fdfb7cccfcf7`，内含 `RELEASE.2026-11-23T00-10-37Z`，AGPLv3 许可），已在本任务中调通 Stack M 与 Stack J。

为避免 Chainguard 免费镜像未来过期回收导致基准不可复现，请开发者本人在登录 `ghcr.io` 后执行以下转存命令：

```sh
docker pull cgr.dev/chainguard/minio@sha256:33c0bd052ced5ed23feb802e08c43dc241129ceeccec4182be87fdfb7cccfcf7
docker tag \
  cgr.dev/chainguard/minio@sha256:33c0bd052ced5ed23feb802e08c43dc241129ceeccec4182be87fdfb7cccfcf7 \
  ghcr.io/zkidp/minio:RELEASE.2026-11-23T00-10-37Z
docker push ghcr.io/zkidp/minio:RELEASE.2026-11-23T00-10-37Z
```

推送完成后，查看新 digest（`docker buildx imagetools inspect ghcr.io/zkidp/minio:RELEASE.2026-11-23T00-10-37Z`），将 `versions.lock` 的 `minio` 更新为：

```toml
# 来源：Chainguard 公开构建的上游原生 MinIO（AGPLv3 许可），转存至 GHCR 以保障基准长期可复现。
minio = "ghcr.io/zkidp/minio:RELEASE.2026-11-23T00-10-37Z@sha256:<推送后的 digest>"
```

---

## 手动启动与查询指南

### 1. Stack M（MinIO + Lakekeeper + DataFusion）

#### 1.1 准备 `.env` 并启动服务

```sh
cp bench/stacks/m/.env.example bench/stacks/m/.env
# 从 versions.lock 复制 minio/postgres/lakekeeper 完整镜像引用（含 @sha256 digest），
# 并填入随机凭据（注意 RUSTFS_ACCESS_KEY / RUSTFS_SECRET_KEY 与 MINIO_ROOT_USER / MINIO_ROOT_PASSWORD 保持一致）。

docker compose -f bench/stacks/m/compose.yaml up -d --wait --wait-timeout 120
```

> 说明：`minio-init` 会自动创建 `lake` 与 `stream-state` 两个桶并退出。由于 MinIO 健康检查端点为 `/minio/health/ready` 而非 RustFS 的 `/health/ready`，在 T14 扩展 `rdl-init` 前请通过以下管理 API 初始化 Lakekeeper（`sts-enabled: true` 经实测兼容 Chainguard MinIO）：

#### 1.2 初始化 Lakekeeper 并灌入 SF1 数据

```sh
set -a && . bench/stacks/m/.env && set +a

# 1) Bootstrap Lakekeeper
curl -fsS -X POST http://127.0.0.1:18181/management/v1/bootstrap \
  -H 'Content-Type: application/json' \
  -d '{"accept-terms-of-use":true}'

# 2) 创建 warehouse `lake`（指向容器内 MinIO）
WH_ID=$(curl -fsS -X POST http://127.0.0.1:18181/management/v1/warehouse \
  -H 'Content-Type: application/json' \
  -d "{
    \"warehouse-name\": \"lake\",
    \"storage-profile\": {
      \"type\": \"s3\", \"flavor\": \"s3-compat\", \"bucket\": \"lake\", \"region\": \"us-east-1\",
      \"endpoint\": \"http://minio:9000\", \"path-style-access\": true,
      \"sts-enabled\": true, \"remote-signing-enabled\": true
    },
    \"storage-credential\": {
      \"type\": \"s3\", \"credential-type\": \"access-key\",
      \"aws-access-key-id\": \"${MINIO_ROOT_USER}\", \"aws-secret-access-key\": \"${MINIO_ROOT_PASSWORD}\"
    },
    \"delete-profile\": { \"type\": \"hard\" }
  }" | sed -n 's/.*"warehouse-id":"\([^"]*\)".*/\1/p')

# 3) 创建 namespace `demo`
curl -fsS -X POST "http://127.0.0.1:18181/catalog/v1/${WH_ID}/namespaces" \
  -H 'Content-Type: application/json' \
  -d '{"namespace":["demo"]}'

# 4) 用同一个 rdl seed 灌入 TPC-H SF1
RDL_ENV_FILE=bench/stacks/m/.env cargo run --release --bin rdl -- seed tpch-sf1
```

#### 1.3 执行查询与清理

T06 合入后，直接使用 `rdl sql` 查询 Stack M：

```sh
RDL_ENV_FILE=bench/stacks/m/.env rdl sql -e "SELECT count(*) FROM demo.lineitem;"
```

清理容器与数据卷：

```sh
docker compose -f bench/stacks/m/compose.yaml down -v
```

---

### 2. Stack J（MinIO + Hive Metastore 3.1.3 + Spark 4.1.4 + Iceberg 1.12.0）

#### 2.1 准备 `.env`、构建并启动服务

```sh
cp bench/stacks/j/.env.example bench/stacks/j/.env
# 从 versions.lock 复制 minio/postgres/hive_metastore/spark/lakekeeper 完整镜像引用（含 @sha256 digest），
# 并填入随机凭据（RUSTFS_ACCESS_KEY / RUSTFS_SECRET_KEY 与 MINIO_ROOT_USER / MINIO_ROOT_PASSWORD 一致）。

docker compose -f bench/stacks/j/compose.yaml build
docker compose -f bench/stacks/j/compose.yaml up -d --wait --wait-timeout 180
```

#### 2.2 灌入同一份 SF1 数据并注册进 Hive Metastore

```sh
set -a && . bench/stacks/j/.env && set +a

# 1) 启动临时 Lakekeeper（seed profile）
docker compose -f bench/stacks/j/compose.yaml --profile seed up -d --wait --wait-timeout 120 lakekeeper

# 2) 初始化临时 Lakekeeper 并用 rdl seed 写入 SF1 到 Stack J 的 MinIO
curl -fsS -X POST http://127.0.0.1:28181/management/v1/bootstrap \
  -H 'Content-Type: application/json' \
  -d '{"accept-terms-of-use":true}'

WH_ID=$(curl -fsS -X POST http://127.0.0.1:28181/management/v1/warehouse \
  -H 'Content-Type: application/json' \
  -d "{
    \"warehouse-name\": \"lake\",
    \"storage-profile\": {
      \"type\": \"s3\", \"flavor\": \"s3-compat\", \"bucket\": \"lake\", \"region\": \"us-east-1\",
      \"endpoint\": \"http://minio:9000\", \"path-style-access\": true,
      \"sts-enabled\": true, \"remote-signing-enabled\": true
    },
    \"storage-credential\": {
      \"type\": \"s3\", \"credential-type\": \"access-key\",
      \"aws-access-key-id\": \"${MINIO_ROOT_USER}\", \"aws-secret-access-key\": \"${MINIO_ROOT_PASSWORD}\"
    },
    \"delete-profile\": { \"type\": \"hard\" }
  }" | sed -n 's/.*"warehouse-id":"\([^"]*\)".*/\1/p')

curl -fsS -X POST "http://127.0.0.1:28181/catalog/v1/${WH_ID}/namespaces" \
  -H 'Content-Type: application/json' \
  -d '{"namespace":["demo"]}'

RDL_ENV_FILE=bench/stacks/j/.env cargo run --release --bin rdl -- seed tpch-sf1

# 3) 提取 8 张表的 metadata-location 生成注册 SQL
echo "CREATE NAMESPACE IF NOT EXISTS hms.demo;" > /tmp/j_register.sql
for tbl in region nation supplier customer part partsupp orders lineitem; do
  LOC=$(curl -fsS "http://127.0.0.1:28181/catalog/v1/${WH_ID}/namespaces/demo/tables/${tbl}" \
    | sed -n 's/.*"metadata-location":"\([^"]*\)".*/\1/p')
  echo "CALL hms.system.register_table(table => 'demo.${tbl}', metadata_file => '${LOC}');" >> /tmp/j_register.sql
done

# 4) 停止并移除临时 Lakekeeper（基准期间不再运行）
docker compose -f bench/stacks/j/compose.yaml --profile seed stop lakekeeper
docker compose -f bench/stacks/j/compose.yaml --profile seed rm -f lakekeeper lakekeeper-migrate

# 5) 通过 Spark 4.1 注册全部 8 张表到 Hive Metastore
SPARK_CID=$(docker compose -f bench/stacks/j/compose.yaml ps -q spark)
docker cp /tmp/j_register.sql "${SPARK_CID}:/tmp/j_register.sql"
docker compose -f bench/stacks/j/compose.yaml exec -T spark \
  /opt/spark/bin/spark-sql --silent --properties-file /etc/rdl-spark/default.conf -f /tmp/j_register.sql
rm -f /tmp/j_register.sql
```

#### 2.3 执行一条查询（`default` 与 `tuned` 两组配置）

通过 `docker exec` 调用容器内 `spark-sql`（`--silent` 输出纯制表符分隔结果，日志定向至 stderr）：

```sh
# 默认配置（default）
docker compose -f bench/stacks/j/compose.yaml exec -T spark \
  /opt/spark/bin/spark-sql --silent --properties-file /etc/rdl-spark/default.conf \
  -e "SELECT count(*) FROM demo.lineitem;"

# 调优配置（tuned）
docker compose -f bench/stacks/j/compose.yaml exec -T spark \
  /opt/spark/bin/spark-sql --silent --properties-file /etc/rdl-spark/tuned.conf \
  -e "SELECT count(*) FROM demo.lineitem;"
```

清理容器与数据卷：

```sh
docker compose -f bench/stacks/j/compose.yaml --profile seed down -v --remove-orphans
```

---

## Stack J 两组 Spark 配置对照（`default` vs `tuned`）

两份配置文件均位于 `bench/stacks/j/conf/`，共用相同的 Iceberg `HiveCatalog` + `S3FileIO` 连接配置（`spark.master=local[*]`、`spark.sql.defaultCatalog=hms`）。

| 配置项 | `default.conf`（Spark 4.1 官方默认） | `tuned.conf`（公开调优配置） | 调优说明 |
| --- | --- | --- | --- |
| `spark.driver.memory` | 未覆盖（默认 `1g`） | `6g` | 适配 12 GB 本机限额；`local[*]` 模式下 driver JVM 同时承载执行器，减少 SF1 复杂 Join 溢出与 GC。 |
| `spark.executor.memory` | 未覆盖（默认 `1g`） | `6g` | 与 driver 内存对齐，便于扩展至独立集群/云上模式（云上 28 GB 限额可由 T14 覆写）。 |
| `spark.memory.fraction` | 未覆盖（默认 `0.6`） | `0.75` | 扩大执行与存储堆比例。 |
| `spark.sql.shuffle.partitions` | 未覆盖（默认 `200`） | `16` | 匹配 4 核机器（4× 核数），避免 SF1 下 200 分区带来的小任务调度开销。 |
| `spark.sql.adaptive.enabled` | 未覆盖（Spark 4.1 默认 `true`） | `true` | 显式声明开启 AQE。 |
| `spark.sql.adaptive.coalescePartitions.enabled` | 未覆盖（默认 `true`） | `true` | 显式声明开启 AQE 小分区合并。 |
| `spark.sql.adaptive.skewJoin.enabled` | 未覆盖（默认 `true`） | `true` | 显式声明开启 AQE 倾斜 Join 优化。 |
| `spark.sql.autoBroadcastJoinThreshold` | 未覆盖（默认 `10m`） | `64m` | 允许广播 TPC-H 中小维度表（`region`、`nation`、`supplier`、`part` 等）。 |
| `spark.sql.parquet.enableVectorizedReader` | 未覆盖（默认 `true`） | `true` | 显式声明启用 Parquet 向量化读取。 |
| `spark.sql.iceberg.vectorization.enabled` | 未覆盖（默认 `true`） | `true` | 显式声明启用 Iceberg 向量化读取。 |
| `spark.serializer` | 未覆盖（默认 JavaSerializer） | `org.apache.spark.serializer.KryoSerializer` | 降低 Shuffle 序列化开销。 |
| `spark.ui.enabled` | 未覆盖（默认 `true`） | `false` | 短生命周期单次查询关闭 Jetty Web UI，减少启动开销。 |

---

## 供 T14 (`rdl-bench`) 对接说明

1. **输出格式**：`spark-sql --silent` 的 stdout 为纯 TSV（字段以 `\t` 分隔，无表头，日志已通过 `log4j2.properties` 重定向至 stderr），T14 可直接将 TSV 行送入 T08 结果比对模块的适配层。
2. **HMS 版本说明**：实测 Apache Hive `4.x`（`standalone-metastore-4.2.1`）移除了 Thrift `get_table` 接口（HIVE-26537），与 Spark 4.1 内置的 `hive-metastore-2.3.10` 客户端不兼容；本栈固定使用官方 `apache/hive:3.1.3`（`SERVICE_NAME=metastore`），详见 `docs/research.md` Q9。
3. **MinIO 健康检查路径**：MinIO 就绪接口为 `/minio/health/ready`（请求 `/health/ready` 返回 HTTP 403），T14 初始化 Stack M/J 时需使用 `/minio/health/ready` 或复用 `compose up --wait` 的容器健康状态。
