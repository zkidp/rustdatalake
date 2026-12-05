# T09 RisingWave 流写入 profile

- **里程碑：** M3
- **前置任务：** T05
- **范围：** `deploy/compose.risingwave.yaml`、`deploy/sql/risingwave/*.sql`、`crates/rdl-init` 中新增的流初始化步骤、`crates/rdl-cli/tests/it_stream_rw.rs`。

## 目标

执行 `rdl up --stream risingwave` 后，RisingWave 持续向 Iceberg 表 `demo.orders_rw` 写入数据，DataFusion 能读到不断增长的快照。

## 要求

1. 服务：meta、compute、frontend 和 compactor 四个服务，镜像使用 `versions.lock` 中的 digest。
   - meta 的后端使用 Postgres 的 `risingwave_meta` 库；
   - 状态存储使用 `hummock+s3`，指向 RustFS 的 `stream-state` 桶，路径前缀为 `risingwave/`，访问方式为 path-style。
2. 流作业 SQL 放在 `deploy/sql/risingwave/orders.sql`，包含三部分：
   - datagen 源：每秒 100 行，字段包括 order_id、customer_id、amount、status、ts；
   - Iceberg sink：使用 REST catalog，指向 Lakekeeper，写入 warehouse `lake`、表 `demo.orders_rw`；
   - 提交间隔为 60 秒。
3. 由 `rdl-init` 新增的步骤 `step_stream_risingwave` 用 `tokio-postgres` 连接 4566 端口执行这份 SQL。这一步必须幂等：对象已经存在时跳过。
4. sink 的配置中保留一个开关，用来关闭该表的内置 Iceberg compaction，由 T11 使用。默认值以 T02 的 Q6 结论为准，并在报告中写明当前取值。

## 验收

- 执行 `rdl up --stream risingwave` 后等待 10 分钟，用 `rdl sql -e "select count(*) from demo.orders_rw"` 每 2 分钟查一次，行数应持续增长。
- 快照数大于等于 8（每 60 秒提交一次）。
- 重启 RisingWave 的全部容器后，写入能自动恢复，行数没有回退。
- 本机内存占用记录进报告，采集方法是 `docker stats` 取一次快照。

## 停止规则

- RisingWave 无法把 RustFS 用作状态存储：停下上报，并附复现步骤。**不要改用 MinIO，也不要改用本地磁盘。**
- Iceberg sink 无法对接 Lakekeeper REST：停下上报。
