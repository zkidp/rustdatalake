# T13 基线栈 J 和 M

- **里程碑：** M5
- **前置任务：** T02、T07
- **范围：** `bench/stacks/j/`、`bench/stacks/m/`、`bench/stacks/README.md`。

## 目标

准备两套对照栈，和 R 栈读同一份 TPC-H Iceberg 数据，并且都能在 SF1 上跑通 22 条查询。

- **J（JVM 基线）：** MinIO + Hive Metastore（standalone）+ Spark SQL + Iceberg runtime。
- **M（消融）：** MinIO + Lakekeeper + DataFusion，只把 R 栈的存储从 RustFS 换成 MinIO。

## 要求

1. 版本使用 T02 Q9 给出的兼容组合，镜像都写成 digest，并追加到 `versions.lock` 的 `[images]` 段。
2. **数据一致性**：三套栈的表必须由同一个写入程序 `rdl_loader::write_tpch` 生成。
   - M 栈直接用 `rdl seed` 写入，只需把 endpoint 指向 MinIO。
   - J 栈用 HMS 作为 catalog。如果 iceberg-rust 不能写 HMS catalog，就先写到 Lakekeeper，再在 Spark 中用 `register_table` 把同一份 metadata.json 注册进 HMS，保证数据文件逐字节相同。用了哪种方式，要在 README 里写明。
3. **J 栈的查询入口**：用 `spark-sql` 执行，或者 Spark Thrift Server 配合 Rust 的 JDBC/Hive 客户端。推荐前者：由 `rdl bench` 通过 `docker exec` 调用，每条查询单独计时。这里允许 Spark 自身是 JVM，但驱动代码仍然用 Rust。
4. **J 栈的两套配置**：
   - `default`：只用官方默认配置；
   - `tuned`：公开写明调优项，至少包括 driver 和 executor 内存、`spark.sql.shuffle.partitions`，以及 AQE 开关。
5. 每套栈都有自己的 `compose.yaml`，暴露的端口与 R 栈错开，三套可以依次启动，互不干扰。

## 验收

- J 栈和 M 栈在 SF1 上跑完 22 条查询，用 T08 的比对模块检查，全部为 MATCH。如果 Spark 的输出格式需要转换，转换逻辑写在比对模块的适配层里，不能改动答案。
- 报告中记录每套栈的冷启动时间和空闲内存，用 `docker stats` 粗测即可，正式数据由 T14 采集。
- 有一份 README，说明如何手动启动每套栈并执行一条查询。

## 停止规则

- HMS、Iceberg 和 Spark 的版本组合互不兼容：改用官方文档推荐的组合，并记录下来。如果仍然不行，停下上报。
- J 栈无法读取同一份数据文件：停下上报。不要分别给 J 栈单独生成一份数据。
