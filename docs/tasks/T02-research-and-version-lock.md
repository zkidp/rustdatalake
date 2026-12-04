# T02 调研与版本冻结（闸门 G0）

- **里程碑：** M0
- **前置任务：** 无
- **范围：** `versions.lock`、`docs/research.md`。不写代码。
- **需要：** 能联网，能读 GitHub、crates.io 和各项目文档。必要时可以用 Docker 拉镜像做最小验证，但验证代码不要提交。

## 目标

回答下面每个问题，给出"是 / 否 / 部分"的结论和证据链接，并冻结版本。后续任务卡都以这里的结论为准。

## 问题清单

| # | 问题 | 影响的任务 |
| --- | --- | --- |
| Q1 | `iceberg`（iceberg-rust）和 `iceberg-catalog-rest` 的最新版本能否对 Lakekeeper 完成建表、追加写入、读快照？ | T04、T07 |
| Q2 | `iceberg-datafusion` 能否通过 REST catalog 把整个 namespace 注册给 DataFusion 查询？能否写入？ | T06 |
| Q3 | 有没有 Rust 的 TPC-H 数据生成器（候选 `tpchgen`、`tpchgen-arrow`）？能否直接生成 Arrow RecordBatch？生成结果和官方 dbgen 是否一致？ | T07 |
| Q4 | RustFS 当前的稳定版本是什么？path-style 访问、multipart upload、`ListObjectsV2` 和条件写入是否正常？ | T03 |
| Q5 | Lakekeeper 稳定版的 bootstrap 和 warehouse API 字段，`s3-compat` flavor 的完整配置，以及能否对 RustFS 下发凭证（STS / remote signing）？ | T04 |
| Q6 | RisingWave 稳定版的 Iceberg sink 接 REST catalog 时需要哪些参数？能否关闭单张表的内置 Iceberg compaction？状态存储能否用 RustFS（`hummock+s3` 自定义 endpoint）？ | T09、T11 |
| Q7 | Arroyo 是否有 Iceberg sink？是否支持 REST catalog 和 S3 兼容 endpoint？默认端口是多少？最近 6 个月的提交和发版是否活跃？ | T10 |
| Q8 | iceberg-compaction（nimtable/iceberg-compaction 或其他纯 Rust 实现）能否对接 REST catalog？以库的形式调用还是以 CLI/服务形式调用？与并发写入怎么处理冲突？ | T11 |
| Q9 | 基线栈 J 用的 Spark、Iceberg runtime、Hive Metastore standalone 和 MinIO，有没有官方文档推荐的兼容版本组合？ | T13 |
| Q10 | `ostrium-labs/loams` 的 `bench/` 目录里有没有与本项目相同的 JVM 对比基准？有没有别的项目已经发布过同类数据？ | G0 |

## 产出

1. `docs/research.md`：每个问题一节，依次写结论、证据链接和对设计的影响。
2. `versions.lock`（TOML）：
   ```toml
   [images]
   rustfs = "rustfs/rustfs@sha256:..."
   lakekeeper = "quay.io/lakekeeper/catalog@sha256:..."
   postgres = "postgres:16@sha256:..."
   risingwave = "..."
   arroyo = "..."
   # 基线栈
   minio = "..."
   hive_metastore = "..."
   spark = "..."

   [crates]
   iceberg = "x.y.z"
   iceberg-catalog-rest = "x.y.z"
   iceberg-datafusion = "x.y.z"
   datafusion = "x.y.z"   # 必须与 iceberg-datafusion 兼容
   tpchgen = "x.y.z"
   ```
   每一项旁边用注释写出它对应的上游版本号。

## 验收

- 10 个问题都有结论，并附至少一个证据链接（源码、文档、issue 或 release note）。
- `versions.lock` 里的每个镜像 digest 都能 `docker pull` 成功；拉取需要 Docker，没有 Docker 时写"未验证"。
- 报告顶部用一段话写清 G0 结论：通过，或因为哪些问题不通过。

## 停止规则

- Q10 发现已经有同等的公开对比基准：先停下，把链接放在报告最前面，不要继续冻结其余版本。
