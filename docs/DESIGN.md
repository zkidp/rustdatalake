# rustdatalake 设计摘要

完整设计文档在 claude.ai 上（仅作者可见），本文件是给开发代理的精简版。两者冲突时，以本文件和任务卡为准，并在报告里指出冲突。

## 目标

1. 在一台 16 GB 内存的机器上，执行 `rdl up` 后 5 分钟内能用 SQL 查到示例 Iceberg 表（暂定指标）。
2. 数据路径上的服务不含 JVM（Postgres 除外，它只存元数据）；项目自身代码全部用 Rust。
3. 流引擎同时支持 RisingWave 和 Arroyo，两者写入的 Iceberg 表都能被 DataFusion 读到。**v1 只包含 RisingWave**：Arroyo v0.16.0 的 Iceberg sink 无法使用 Lakekeeper 下发的 STS 临时凭据（缺少 `s3.session-token` 映射），实测写不进去，按 T10 停止规则推迟到 v1.1，详见 `docs/reports/T10.md`。
4. 小文件合并单独接入 iceberg-compaction，不依赖任何流引擎。
5. 基准先在本机跑通，再在 Google Cloud 上正式测试并发布结果（预算 20 美元）。

**非目标：** 高可用、多租户、Kerberos、Hadoop API 兼容；v1 不做 Helm/K8s。

## 拓扑

```
                 rustdatalake CLI (rdl)
      up · init · seed · sql · compact · status · bench
                          │
   ┌──────────────── 计算层（各自可选）────────────────┐
   │ RisingWave   Arroyo   rdl-sql(DataFusion)  iceberg-compaction │
   └───────┬───────────────────────────────────────┬──┘
           │ Iceberg REST（元数据）                  │ 数据文件读写
           ▼                                       │
      Lakekeeper :8181 ──► Postgres :5432          │
           │ metadata.json · 凭证下发                │
           ▼                                       ▼
      RustFS :9000   桶 lake（Iceberg 数据） · 桶 stream-state（流引擎状态/检查点）
```

| 组件 | 角色 | 端口 | compose profile |
| --- | --- | --- | --- |
| RustFS | S3 兼容对象存储 | 9000 API、9001 控制台 | 常驻 |
| Postgres 16 | Lakekeeper 与 RisingWave meta 的元数据库 | 5432 | 常驻 |
| Lakekeeper | Iceberg REST Catalog | 8181 | 常驻 |
| RisingWave | 流处理 → Iceberg | 4566 | `risingwave` |
| Arroyo（v1.1） | 流处理 → Iceberg | 5115 | `arroyo` |
| iceberg-compaction | 小文件合并 | 无 | `compaction` |
| rdl-sql | DataFusion + iceberg-rust 的 SQL 终端 | 无（内嵌在 CLI） | — |

**设计取舍**

- 启用 iceberg-compaction 的表，要关闭 RisingWave 对它们的内置 Iceberg compaction，避免两边并发提交产生冲突。
- RisingWave 与 Arroyo 可以同时启用，但各写各的表（`demo.orders_rw`、`demo.orders_arroyo`）。
- S3 一律使用 path-style 访问。
- 所有镜像固定到 digest（记在 `versions.lock`），升级走 PR，由 CI 把关。

## CLI

| 命令 | 作用 |
| --- | --- |
| `rdl up [--stream risingwave\|arroyo\|both] [--compaction] [--seed tpch-sf1]` | 拉起服务，再执行 init 和 seed |
| `rdl init` | 执行下面的第 1–4 步 |
| `rdl seed <dataset>` | 灌入示例数据 |
| `rdl sql [-e "<query>"]` | DataFusion SQL 终端，已连好 catalog |
| `rdl compact <table> [--target-file-size 128MB]` | 立即合并一张表 |
| `rdl status` | 服务健康、端点、warehouse、表数量 |
| `rdl down [--volumes]` | 停止服务；`--volumes` 同时清空数据 |
| `rdl bench <stack\|all> [--profile local\|cloud]` | 跑基准 |
| `rdl migrate plan\|run\|validate\|status`（v1.1） | 把 HMS 中的 Iceberg 表（S3 或 HDFS 上）迁到 Lakekeeper + RustFS，设计见 `docs/MIGRATION.md` |

**初始化步骤（全部幂等）**

1. 等待 RustFS 健康，然后建桶 `lake` 和 `stream-state`；`BucketAlreadyOwnedByYou` 视为成功。
2. 等待 Lakekeeper 健康，然后调用 `POST /management/v1/bootstrap`；返回 409 视为已初始化。
3. 调用 `POST /management/v1/warehouse` 建 warehouse `lake`：`s3-compat`、`path-style-access: true`，endpoint 用 RustFS 的容器内地址。如果已存在，就校验配置是否一致，不一致则报错，不覆盖。
4. 建 namespace `demo`。
5. `seed tpch-sf1`：用 Rust 生成 TPC-H SF1 数据，再通过 iceberg-rust 追加写入 `demo.*`。
6. `--stream`：RisingWave datagen 写入 `demo.orders_rw`；Arroyo 测试数据源写入 `demo.orders_arroyo`。
7. `--compaction`：默认每 10 分钟合并一次 `demo.orders_*`。
8. 冒烟检查：`demo.lineitem` 行数正确，且每张流表都有新快照，然后打印"就绪"。

**凭据：** 首次运行随机生成并写入 `.env`（已加入 gitignore）；绝不硬编码。

## 基准

**对照栈**

| 栈 | 对象存储 | Catalog | 引擎 |
| --- | --- | --- | --- |
| R（全 Rust） | RustFS | Lakekeeper | DataFusion |
| J（JVM 基线） | MinIO | Hive Metastore | Spark SQL + Iceberg |
| M（消融） | MinIO | Lakekeeper | DataFusion |

三套栈读同一份由同一写入程序生成的 Iceberg 数据。

**指标：** 空闲内存（初始化后静置 5 分钟，取 cgroup `memory.current` 总和）、峰值内存（每秒采样）、冷启动时间（`compose up` 到第一条查询成功）、TPC-H 22 条查询逐条延迟、镜像总体积、CPU 秒（cgroup `cpu.stat`）。

**方法**

- 每个规模下每套栈：1 次冷启动加 5 轮热查询；报告中位数和最小–最大值，不剔除任何数据。
- 运行顺序随机交错；三套栈使用相同的 cgroup 限额。
- 每条查询结果与参考答案逐行比对（容差 1e-6）。不一致的标 MISMATCH，不计入汇总；失败或超时（600 秒）的记 FAIL，不重试。
- JVM 栈分别跑默认配置和公开的调优配置，两组结果都报告。

**阶段**

- 本机阶段：只跑 SF1，结果仅内部使用。
- 云上阶段：等本机阶段全部成功后才开始。使用 Google Cloud us-central1 的 c3-standard-8（8 vCPU、32 GB，按需实例，不用 Spot），跑 SF1 和 SF10。每次新开虚拟机，记录机器规格，跑完立即删除。预算在 15 美元时提醒，20 美元为上限（按不扣除赠金的实际消耗计）。原计划用 AWS m7i.2xlarge，2026-12-07 因开发者有 Google Cloud 赠金改用规格相同的 c3-standard-8；基准不依赖云厂商的托管服务，换云不影响可比性。
- 只发布云上阶段结果：原始 CSV、镜像 digest、全部配置，以及复现命令 `rdl bench all --profile cloud`。

## v1.1 迁移工具

从 J 风格的栈（MinIO + Hive Metastore + Spark）或 Hadoop 风格的栈（HDFS + Hive Metastore + Spark）迁到 rustdatalake 的工具 `rdl migrate`，完整设计见 [`MIGRATION.md`](MIGRATION.md)。要点：

- 发现 HMS 中的 Iceberg 表，把可达文件复制到 RustFS，再用 Lakekeeper 的 register 接口注册；快照历史（快照 id、序列号、schema、分区规格、refs）不变。
- S3 源桶名和前缀不变时，逐字节复制，不改写元数据。HDFS 源或 S3 换桶名、前缀时，按 `--map-prefix` 改写元数据中的路径（语义参照 Iceberg Java `RewriteTablePath`），数据文件仍逐字节复制。
- 迁移工具不依赖 JVM 和 libhdfs：HMS 用纯 Rust 的 `hive_metastore`，HDFS 用纯 Rust 的 `hdfs-native`。
- 开启 Kerberos 的集群只走 token：HDFS 用 delegation token 文件，HMS 用 `--tables-file`。不在 v1.1 中实现 GSSAPI。
- 对源只读；`plan` 即 dry-run；执行可重复、可续跑，并支持源冻结后的最后一次增量同步。目标上已有同 key 的其他对象时绝不覆盖。
- 非 Iceberg 的 Hive 表和视图不迁移，在计划中逐表列出。不做原地注册。
