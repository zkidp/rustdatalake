# T13 基线栈 J 和 M

- **里程碑：** M5
- **前置任务：** T02、T07
- **范围：** `bench/stacks/j/`、`bench/stacks/m/`、`bench/stacks/README.md`。

## 目标

准备两套对照栈，和 R 栈读同一份 TPC-H Iceberg 数据，并且都能在 SF1 上跑通 22 条查询。

- **J（JVM 基线）：** MinIO + Hive Metastore（standalone）+ Spark SQL + Iceberg runtime。
- **M（消融）：** MinIO + Lakekeeper + DataFusion，只把 R 栈的存储从 RustFS 换成 MinIO。

## 要求

1. **版本（已定）**：J 栈使用 **Spark 4.1**（选 Iceberg 1.12 官方维护列表里最新的 Spark，避免"拿老版本当靶子"的质疑）。
   - 选用最新的 `apache/spark:4.1.x` 官方镜像，Scala 2.13，Java 17 或 21，取官方提供的那个；
   - 搭配 `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` 和 `iceberg-aws-bundle:1.12.0`；
   - Hive Metastore 沿用 T02 Q9 的 `standalone-metastore-4.2.1`。
   - 先核验镜像 tag 和 Maven 坐标确实存在，再把 `versions.lock` 中标注"待 T13 替换"的 `spark` 和 `iceberg-spark-runtime` 两行替换为 4.1 的 digest 和坐标，并删除"待替换"说明。同时更新 `docs/research.md` 的 Q9 一节，写明改用 4.1 的决定和理由。
   - Spark 4.1 与 HMS 4.2.1 的 Thrift 互操作不通时，按停止规则处理，**不要**自行退回 3.5。
2. **MinIO 镜像转存**：`versions.lock` 中的 `cgr.dev/chainguard/minio` 免费镜像可能不会长期保留这个 digest，届时基准就无法复现。由代理编写转存命令，由**开发者本人执行**（代理不得用开发者的凭据推送）：
   ```sh
   docker pull cgr.dev/chainguard/minio@sha256:<versions.lock 中的 digest>
   docker tag  <同上> ghcr.io/zkidp/minio:RELEASE.2026-11-23T00-10-37Z
   docker push ghcr.io/zkidp/minio:RELEASE.2026-11-23T00-10-37Z
   ```
   推送完成后，把 `versions.lock` 的 `minio` 改为 `ghcr.io/zkidp/minio:<tag>@sha256:<推送后的 digest>`，并保留注释说明来源是 Chainguard 构建、AGPL 许可。转存前先用这个 Chainguard 镜像把 J 栈和 M 栈调通，避免转存不能用的版本。
3. **数据一致性**：三套栈的表必须由同一个写入程序 `rdl_loader::write_tpch` 生成。
   - M 栈直接用 `rdl seed` 写入，只需把 endpoint 指向 MinIO。
   - J 栈用 HMS 作为 catalog。如果 iceberg-rust 不能写 HMS catalog，就先写到 Lakekeeper，再在 Spark 中用 `register_table` 把同一份 metadata.json 注册进 HMS，保证数据文件逐字节相同。用了哪种方式，要在 README 里写明。
4. **J 栈的查询入口**：用 `spark-sql` 执行，或者 Spark Thrift Server 配合 Rust 的 JDBC/Hive 客户端。推荐前者：由 `rdl bench` 通过 `docker exec` 调用，每条查询单独计时。这里允许 Spark 自身是 JVM，但驱动代码仍然用 Rust。
5. **J 栈的两套配置**：
   - `default`：只用官方默认配置；
   - `tuned`：公开写明调优项，至少包括 driver 和 executor 内存、`spark.sql.shuffle.partitions`，以及 AQE 开关。
6. 每套栈都有自己的 `compose.yaml`，暴露的端口与 R 栈错开，三套可以依次启动，互不干扰。

## 验收

- J 栈和 M 栈在 SF1 上跑完 22 条查询，用 T08 的比对模块检查，全部为 MATCH。如果 Spark 的输出格式需要转换，转换逻辑写在比对模块的适配层里，不能改动答案。
- 报告中记录每套栈的冷启动时间和空闲内存，用 `docker stats` 粗测即可，正式数据由 T14 采集。
- 有一份 README，说明如何手动启动每套栈并执行一条查询。

## 停止规则

- Spark 4.1、Iceberg 1.12 和 HMS 4.2.1 组合不兼容：可以先在 HMS 版本上找兼容组合（例如 `apache/hive:4.0.1`），并记录下来；Spark 必须保持 4.1。如果仍然不行，停下上报，由开发者决定是否退回 Spark 3.5。
- J 栈无法读取同一份数据文件：停下上报。不要分别给 J 栈单独生成一份数据。
