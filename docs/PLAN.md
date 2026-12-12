# rustdatalake 开发规划

整个开发拆成 9 个里程碑、31 张任务卡（T18 为 T08 之后追加的性能调查，T19 为 T15 首次试跑后追加的修复；M8 为 v1.1 迁移工具，含 T27、T28、T31、T32，设计见 `docs/MIGRATION.md`；M9 为行业场景基准）。每张卡的规模控制在编码代理一次会话能完成的量，并且都有明确的验收命令和停止规则。卡片在 `docs/tasks/` 下。

## 里程碑与任务

| 里程碑 | 任务 | 前置 | 谁来做 | 产出 |
| --- | --- | --- | --- | --- |
| **M0 骨架与调研** | T01 仓库骨架 | — | 代理 | Cargo workspace、CI、许可证 |
|  | T02 调研与版本冻结 | — | 代理（需联网） | `versions.lock`、`docs/research.md` |
| **M1 基础栈** | T03 基础 compose | T01、T02 | 代理 | `deploy/compose.yaml`（RustFS、PG、Lakekeeper） |
|  | T04 `rdl init` | T03 | 代理 | `rdl-init` crate，幂等初始化 |
|  | T05 `rdl up/down/status` | T04 | 代理 | CLI 编排、`.env` 生成 |
| **M2 批查询** | T06 `rdl sql` | T04 | 代理 | `rdl-sql` crate |
|  | T07 加载器与 `seed tpch-sf1` | T04 | 代理 | `rdl-loader` crate |
|  | T08 TPC-H 正确性套件 | T06、T07 | 代理 | 22 条查询加参考答案比对 |
| **M3 流写入** | T09 RisingWave profile | T05 | 代理 | profile `risingwave`、`demo.orders_rw` |
|  | T10 Arroyo profile（推迟到 v1.1） | T05 | 代理 | profile `arroyo`、`demo.orders_arroyo` |
| **M4 合并与端到端** | T11 iceberg-compaction | T09 或 T10 | 代理 | profile `compaction`、`rdl compact` |
|  | T12 端到端与 CI | T08、T09、T11 | 代理 | `rdl up` 全流程、CI 冒烟测试、README |
| **M5 基准（本机）** | T13 基线栈 J 和 M | T02、T07 | 代理 | `bench/stacks/` |
|  | T14 基准框架 | T08、T13 | 代理 | `rdl-bench` crate、`rdl bench` |
|  | T18 DataFusion 读 Iceberg 偏慢的调查 | T08 | 代理调查，修复需开发者批准 | `docs/reports/T18.md`、定位结论与修复 |
|  | T19 J 栈 spark-sql 输出解析修复 | T14 | 代理 | `spark.rs` 分帧、FAIL 时保存原始输出 |
|  | T20 RustFS 比 MinIO 慢的调查 | T15 | 代理调查，只允许 RustFS 配置类修复 | `docs/reports/T20.md` |
|  | T21 上游 issue 查重与完善 | 无 | 代理起草，**开发者本人提交** | `docs/upstream/` |
|  | T15 本机阶段试跑 | T14、T18 | **开发者本人**，代理协助分析 | `results/local/`、闸门结论 |
| **M6 基准（云上）与发布** | T16 Google Cloud 运行脚本 | T14 | 代理写脚本，**开发者本人执行** | `deploy/gcp/` |
|  | T17 报告生成与发布 | T15、T16 | 代理 | 图表、`results/README.md` |
|  | T22 镜像体积口径修复 | 无 | 代理 | 与存储后端无关的镜像体积、离线补算 |
|  | T23 RustFS 分配器回收延迟 A/B | T20 | 代理测量，**开发者本人发上游评论** | `docs/reports/T23.md`、#10059 跟进评论草稿 |
|  | T24 RustFS 空闲内存回落与缺页定位 | T23 | 代理测量 | `docs/reports/T24.md`，为上游修复 PR 提供依据 |
| **M7 v1.0 发布** | T25 发布流水线 | 无 | 代理写工作流，**开发者本人发布** | 四平台预编译包、GHCR compactor 镜像、`docs/RELEASE.md` |
|  | T26 v1.0 文档与版本号 | 无 | 代理 | 英文 README、`README_ZH.md`、`CHANGELOG.md`、版本 1.0.0 |
| **M8 v1.1 迁移工具** | T27 迁移核心（S3 源）：发现、计划、复制、注册 | 无 | 代理 | `rdl-migrate` crate、`rdl migrate plan/run`、`it_migrate`（以 J 栈为源） |
|  | T28 迁移校验、状态与切换文档 | T27 | 代理 | `rdl migrate validate/status`（按映射比较）、s3a 支持、README 迁移章节、`it_migrate_validate` |
|  | T31 路径改写 | T27、T28 | 代理 | `--map-prefix`、改写 metadata/manifest list/manifest/position delete、增量改写、`it_migrate_rewrite`（S3 换桶名和前缀） |
|  | T32 HDFS 源 | T31 | 代理 | `hdfs-native` 源存储、HA、token 文件、测试用 HDFS 栈、README HDFS 部分、`it_migrate_hdfs` |
| **M9 行业场景基准** | T29 分行每日损益批量基准 | 无（复用 T13、T14） | 代理，本机 SF1 必做 | 模拟银行总账数据 `rdl seed bank-sf1`、P1–P8 每日损益作业、`--workload bank`、`docs/reports/T29.md` |
|  | T30 实时反欺诈（同步判定后放行）设计 | 无 | 协调者写设计 | [`docs/FRAUD.md`](FRAUD.md)：RisingWave 对比 Spark Structured Streaming 与 Flink，W1 同步反欺诈、W2 异步反洗钱，测判定时延、特征新鲜度、检出率、可持续吞吐和资源；拆为 T33–T37 |
|  | T33 反欺诈基准公共部分 | 无 | 代理 | `rdl-fraud`、`bench/fraud/CONTRACT.md`、判定服务、发生器、一致性检查、`ref` 组 |
|  | T34 RisingWave 实现 | T33 | 代理 | `r/direct-default`、`r/direct-tuned`、`r/redis` |
|  | T35 Spark 基线 | T33 | 代理 | `j/default`、`j/tuned`、`j/tuned-kafka` |
|  | T36 Flink 基线 | T33 | 代理 | `f/default`、`f/tuned`、`f/tuned-kafka` |
|  | T37 正式运行与报告 | T34、T35、T36 | 代理在测试机 `rdl-dev3` 上运行（8 vCPU）；2026-12-13 已合并 | [卡](tasks/T37-fraud-formal.md)：RisingWave 调优在 rdl-dev3 重新标定 → 9 组 × W1/W2 逐档正式运行 → 数据集回放、落湖、冷启动 → 图表与报告 |
|  | T38 银行批量 SF10 关联修复 | T29 | 代理在 `rdl-dev` 上运行 | 扫描算子统计信息、`r/joins` 组、`bank_jobs.csv` 修复；SF10 下 R 跑完 12/12 并与 J 对比 |
| **M10 企业平台对标** | E 企业平台对标设计 | 无 | 协调者写设计 | [`docs/ENTERPRISE.md`](ENTERPRISE.md)：与 Databricks、Snowflake、AWS、Fabric 的 Iceberg 互通（E1）和托管服务成本对比（E2）；拆为 T39–T42 |
|  | T39 通用 Iceberg REST catalog 连接 | 无 | 代理 | OAuth2/token/请求头、凭据下发不改写地址、ADLS 与 GCS、SigV4 查重与方案 |
|  | T40 互通矩阵 | T39 | 代理，需平台账号 | Databricks、Snowflake 优先，三个方向 × 八类用例 |
|  | T41 托管服务批量成本对比 | T38、T40 | 代理，花钱 | 银行作业 SF10/SF100，按账单比每次作业花费 |
|  | T42 托管服务实时对照 | T37、T41 | 代理，花钱 | 托管 Flink、Databricks 实时模式 |
| **上游贡献** | T43 RustFS：STS 会话策略接受标准 KMS ARN | 无 | 代理准备，**开发者审阅后推送并开 PR** | 修 [rustfs#10245](https://github.com/rustfs/rustfs/issues/10245)，本地分支 + PR 描述草稿 |
|  | T44 Arroyo：Iceberg sink 的 path-style 与 STS token | 无 | 同上 | 修 [arroyo#1244](https://github.com/ArroyoSystems/arroyo/issues/1244) 第 1、2 点 |
|  | T45 Iceberg：Flink 2.x 文档的 Hive 连接器 404 | 无 | 同上 | 直接提文档 PR（替代跟踪表第 14 行的 issue 草稿） |
| **M11 零售 ERP 实时数仓** | T46 可行性验证（1 GB） | 无 | 代理在 `rdl-dev2` 上运行 | [设计](ERP.md)、[卡](tasks/T46-erp-probe.md)：RisingWave 写更新和删除是否正确、`rdl sql` 读取、删除文件由谁合并、`run_id` 重跑、分区裁剪基线；只验证不修复 |
|  | T47 补缺口 | T46 | 代理 | 并行读取的分区裁剪、compactor 合并带删除的文件；M12 还需要按文件 min/max 跳过文件和行组统计信息裁剪（INGEST.md 5.5）；卡在 T46 之后写。T48–T51（20 GB 正式运行、实时大屏、对照组）开发者 2026-12-12 决定搁置 |
| **M12 实时入湖** | INGEST 设计 | 无 | 协调者写设计 | [`docs/INGEST.md`](INGEST.md)（2026-12-13 设计稿 v2，已按第一轮评审修改）：只追加的交易流水入湖，在 1 秒、10 秒、60 秒三档新鲜度下，比写入、存储、目录、合并、查询的总资源；阶段 A 各写入程序写同一套 R 湖层，阶段 B 用同一速率浸泡比较 R 湖层和 J 湖层；正式运行在 rdl-dev3；拆为 T52–T55，T55 依赖 T47 补齐过滤下推；第 8 节问题开发者 2026-12-13 全部确定 |
|  | T52 可行性验证 | 无 | 代理在 `rdl-dev2` 上运行 | [卡](tasks/T52-ingest-probe.md)：每秒提交加并发合并 1 小时、快照过期与文件清理、Iceberg Java 经 Lakekeeper 写 RustFS、Kafka Connect sink 源码构建、对象存储请求计数、写放大；只验证不实现 |
|  | T53–T55 | T52（T55 还依赖 T47） | 代理 | `rdl ingest` 与测量程序、JVM 对照组、在 `rdl-dev3` 正式运行；卡在 T52 之后写 |
| **M13 展示与推广** | T56 示例展示页面 | 无 | 代理（开发者本机即可） | [卡](tasks/T56-showcase-site.md)：GitHub Pages 单页，架构图、可交互的批量与实时基准图表、终端演示、上游贡献；数据由新子命令 `rdl bench site` 从 `results/` 生成并在 CI 中校验一致；派发前开发者确认浏览器 JavaScript、开启 Pages、默认地址 |

## 依赖与并行

```mermaid
graph LR
  T01 --> T03
  T02 --> T03
  T03 --> T04 --> T05
  T04 --> T06
  T04 --> T07
  T06 --> T08
  T07 --> T08
  T05 --> T09
  T05 --> T10
  T09 --> T11
  T10 -.或.-> T11
  T08 --> T12
  T09 --> T12
  T11 --> T12
  T02 --> T13
  T07 --> T13
  T08 --> T14
  T13 --> T14
  T14 --> T15
  T08 --> T18
  T18 --> T15
  T14 --> T19
  T19 --> T15
  T14 --> T16
  T15 --> T17
  T16 --> T17
  T27 --> T28
  T28 --> T31
  T31 --> T32
```

可以同时分给不同代理的几组（每组内的任务互不修改对方的文件）：

1. T01 和 T02。
2. T06 和 T07，都在 T04 之后。
3. T09、T10 和 T13，在 T05 和 T07 之后。
4. T14、T11 和 T18。

## 闸门

| 闸门 | 位置 | 通过条件 | 不通过时 |
| --- | --- | --- | --- |
| G0 | T02 完成后 | 调研问题都有明确的"是/否"和证据；没有发现已有同等的对比基准 | 发现已有同等基准：停止开发，重新评估项目定位；Arroyo 不支持 Iceberg REST：T10 推迟到 v1.1 |
| G1 | T08 完成后 | SF1 上 22 条查询全部与参考答案一致 | 列出失败的查询，评估是否需要向上游提 issue；不改写查询 |
| G2 | T12 完成后 | CI 在干净的 runner 上通过，`rdl up` 到"就绪"不超过 5 分钟（2026-12-10 起 CI 在编译测试时并行预拉 `rdl up` 的四个镜像，`it_e2e` 仍从无容器、无数据卷开始；拉镜像耗时在 CI 日志中单独打印，用户首次运行含拉镜像的冷启动时间见 README） | 定位最慢的步骤，单独开任务处理 |
| G3 | T15 完成后 | 本机阶段三套栈全部跑完，没有 FAIL 和 MISMATCH | 不开云实例，先修问题 |
| G4 | T16 执行中 | Google Cloud 累计费用（不扣除赠金）低于 20 美元 | 立即运行 `cleanup.sh` 删除资源，汇报 |

## 派发方式

1. 打开本仓库根目录，对代理说：
   > 读 AGENTS.md、docs/DESIGN.md、docs/PLAN.md，然后完成 docs/tasks/T04-rdl-init.md。完成后按报告模板写报告。

   Codex 会自动读取根目录的 `AGENTS.md`。Antigravity 也请让它先读 `AGENTS.md`，因为它是否会自动加载这个文件取决于版本。
2. 一张卡对应一个分支和一个 PR。合并前看报告里的"验收结果"和"与设计不一致之处"两栏。
3. 进度记录在下表；每合并一张卡就更新一行。

## 进度

| 任务 | 状态 | 分支 / PR | 报告 |
| --- | --- | --- | --- |
| T01 | 已合并 | [#1](https://github.com/zkidp/rustdatalake/pull/1) | [T01](reports/T01.md) |
| T02 | 已合并（G0 通过） | [#2](https://github.com/zkidp/rustdatalake/pull/2) | [T02](reports/T02.md) |
| T03 | 已合并 | [#3](https://github.com/zkidp/rustdatalake/pull/3) | [T03](reports/T03.md) |
| T04 | 已合并 | [#4](https://github.com/zkidp/rustdatalake/pull/4) | [T04](reports/T04.md) |
| T05 | 已合并 | [#9](https://github.com/zkidp/rustdatalake/pull/9) | [T05](reports/T05.md) |
| T06 | 已合并 | [#5](https://github.com/zkidp/rustdatalake/pull/5) | [T06](reports/T06.md) |
| T07 | 已合并 | [#6](https://github.com/zkidp/rustdatalake/pull/6) | [T07](reports/T07.md) |
| T08 | 已合并（G1 通过，22/22 MATCH） | [#8](https://github.com/zkidp/rustdatalake/pull/8) | [T08](reports/T08.md) |
| T09 | 已合并 | [#12](https://github.com/zkidp/rustdatalake/pull/12) | [T09](reports/T09.md) |
| T10 | 推迟到 v1.1（停止规则：Arroyo sink 不支持 STS 临时凭据） | [#11](https://github.com/zkidp/rustdatalake/pull/11) | [T10](reports/T10.md) |
| T11 | 已合并（30 文件合并为 1，守护 1 小时 0 失败提交） | [#14](https://github.com/zkidp/rustdatalake/pull/14) | [T11](reports/T11.md) |
| T12 | 已合并（G2 通过，完整 `rdl up` 145.5s） | [#15](https://github.com/zkidp/rustdatalake/pull/15) | [T12](reports/T12.md) |
| T13 | 已合并 | [#7](https://github.com/zkidp/rustdatalake/pull/7) | [T13](reports/T13.md) |
| T14 | 已合并 | [#13](https://github.com/zkidp/rustdatalake/pull/13) | [T14](reports/T14.md) |
| T15 | 完成（第 2 次复跑 4 组全部 132/132 MATCH，G3 通过；离散度超标的解释已接受，放行 T16） |  | [T15](reports/T15.md) |
| T16 | 已合并（#21）：`deploy/gcp/` 四个脚本仅经 `--dry-run` 验证；两轮云上运行（主运行为手动机器 `us-west1-b`，复跑 `us-central1-b`）热轮中位数偏差全部在 15% 以内，估算毛费用低于 2 美元 | `task/T16-gcp-run-scripts` | 自动建删路径尚未实跑 |
| T17 | 已合并：第 1 阶段 `rdl bench report` 与 `--compare`（#18）；第 2 阶段云上两轮结果、图表与 `results/README.md`（#22）。尚未在公开渠道发布 | [#18](https://github.com/zkidp/rustdatalake/pull/18)、[#22](https://github.com/zkidp/rustdatalake/pull/22) | [T17](reports/T17.md) |
| T21 | 已合并（3 个新 issue 已提交：iceberg-rust#3847、rustfs#10059、arroyo#1244；#3784、#166 下已发支持评论） | [#19](https://github.com/zkidp/rustdatalake/pull/19) | [T21](reports/T21.md) |
| T20 | 已合并（根因在 RustFS 上游读路径，内核态 CPU 为 MinIO 的 2.4–3.25 倍；无可用配置修复，issue 草稿待开发者提交） | [#17](https://github.com/zkidp/rustdatalake/pull/17) | [T20](reports/T20.md) |
| T22 | 已合并（根因是 Docker 29.8.0 改了 containerd 存储下 `.Size` 的含义；主指标改为压缩下载体积：R 398 / M 326 / J 1606 MiB；新增 `rdl bench backfill-image-sizes`） | [#20](https://github.com/zkidp/rustdatalake/pull/20) | [T22](reports/T22.md) |
| T23 | 已合并：推测成立。设 `MIMALLOC_PURGE_DELAY=100–1000` 后 RustFS 内核态 CPU 降约 64%、缺页降 98% 以上，总 CPU 略低于 MinIO；首字节延迟仍差 1.46 ms，空闲回收未验证。#10059 跟进评论已发布（2026-12-08） | `task/T23-rustfs-purge-delay` | #23 `80fda7d` |
| T24 | 已合并：`purge_delay=100/1000` 在读取后空闲 60–90 秒随 `allocator_reclaim` 回到基线（+2–2.5 MiB），关闭回收则不回落；推荐方案 B 回到 mimalloc 默认 `1000 ms`。1.0.7 阶段汇总无缺页字段，方案 A 列出 4 处候选分配点 | `task/T24-rustfs-idle-reclaim` | #24 `bff3281` |
| T25 | 已合并：`release.yml` 构建 5 个平台预编译包（Linux/macOS 约 49–57 MiB，Windows 101 MiB）与原生双架构 compactor 镜像；打标签只创建草稿 Release，复用并校验已固定的镜像；`rdl --version` 可用。发布第 1–4 步已完成（2026-12-08）：compactor 镜像 `1.0.0` 已发布并公开，digest 固定于 #27 `dd38c14`；rdl-dev 上用 1.0.0 Linux 包从空目录 `rdl up --stream risingwave --compaction --seed tpch-sf1` 92.9 s 就绪（G2 复核通过，compactor 从 GHCR 拉取）。全新 Ubuntu 26.04 x86_64 云主机（4 核 16 GB，仅装 Ubuntu 源 `docker.io` 29.1.3 + `docker-compose-v2`）用同一 1.0.0 包冷启动：349.9 s 就绪，超出 5 分钟，其中 `stream-compose` 255.5 s（首次拉取 RisingWave 镜像，解压后 11.1 GB）；镜像已缓存后再次 `rdl up` 94.0 s 就绪；SF1 Q1 聚合结果正确（2026-12-08）。`v1.0.0` 已发布（2026-12-08，[Release](https://github.com/zkidp/rustdatalake/releases/tag/v1.0.0)；打标签那次的 `release` job 因缺 `GH_REPO` 失败，草稿由该次运行校验过的产物手动创建，工作流已在 #30 修复） | [#25](https://github.com/zkidp/rustdatalake/pull/25) `1546e8d` | [T25](reports/T25.md) |
| v1.1.0 | 已发布（2026-12-11，[Release](https://github.com/zkidp/rustdatalake/releases/tag/v1.1.0)）：`rdl migrate`（T27/T28/T31/T32）、外部 Iceberg REST catalog（T39）、扫描统计信息（T38）。流程按 `docs/RELEASE.md`：#48 版本与 CHANGELOG → 发布 compactor `1.1.0`（run 48638675151，匿名可拉、amd64+arm64）→ #49 固定 digest `3fe87dd` → 打标签 `v1.1.0`（run 48657412949 全部 job 通过，草稿 6 个附件）→ 本机与 rdl-dev 核对 SHA256SUMS → rdl-dev 用 Linux 包 `rdl up --stream risingwave --compaction --seed tpch-sf1` 94.1 s 就绪（镜像已缓存，compactor 从 GHCR 按 digest 拉取）→ 发布 | [#48](https://github.com/zkidp/rustdatalake/pull/48) `a1b8546`、[#49](https://github.com/zkidp/rustdatalake/pull/49) `3fe87dd` | — |
| T26 | 已合并：README 改为英文为主（附基准结论表、已知限制、上游贡献），新增 `README_ZH.md`、`CHANGELOG.md`，版本 1.0.0。发现 `rdl --version` 不可用，已转入 T25 | [#26](https://github.com/zkidp/rustdatalake/pull/26) `9349ae6` | [T26](reports/T26.md) |
| T29 | 已合并（本机 SF1）：五组 360 次比对全部 MATCH；每日作业热轮中位数 R 22.1 s、M 20.1 s、J tuned 76.6 s、J default 114.4 s，CPU 约为 J tuned 的 20%；P9（大表关联）占作业 41–51%，DataFusion hash join 内存涨约 3 GiB，DataFusion 54 的 hash join 不能落盘（apache/datafusion#24768），SF1 未触及 `r/spill` 上限。本机 SF10 已跑（#33）：J 两组 84/84 MATCH，J tuned 热作业 481.7 s；R default、M 在 P2、P9 被 cgroup OOM 杀掉，`r/spill` 在 P2、P9、P12 报 `ResourcesExhausted`（21 次中 3 次卡到 600 s 超时），根因是 hash join 构建侧不能落盘；能跑完的 10 条 R 为 J tuned 的 0.82 倍（SF1 为 0.26 倍）；datafusion#24768 评论草稿就绪未发 | [#32](https://github.com/zkidp/rustdatalake/pull/32) `a699882`、[#33](https://github.com/zkidp/rustdatalake/pull/33) `31bd648` | [T29](reports/T29.md) |
| T30 | 设计已写（[FRAUD.md](FRAUD.md)，2026-12-09）。已定：消息队列 Redpanda 为主、Kafka 整栈对照；JVM 基线含 Spark 与 Flink；数据用自带发生器加 Sparkov（反欺诈）、IBM AML（反洗钱）回放。正式结果在新测试机 `rdl-dev2` 上跑（是否临时升到 8 vCPU 待定）。拆为 T33–T37 | — | — |
| T33 | 完成（#37、#43 已合并）：`rdl-fraud` crate、`bench/fraud/CONTRACT.md`（Redis 改为字符串键 + JSON 值，主题单分区、告警按 offset 首次成立）、判定服务、开环发生器、一致性检查、`ref`/`ref-kafka` 组；XGBoost 纯 Rust 推理与 Python 逐位相同；`it_fraud_ref` W1/W2 全部 MATCH。数据集后续（`task/T33-datasets`）：Sparkov W1 与 IBM AML HI-Small W2 回放一致性全部 MATCH（Sparkov 离线判定 10000 MATCH），全文件解析 0 失败；Sparkov 正式模型（AUC 0.997，只作记录）提交在 `bench/fraud/model/sparkov/`，Rust 与 Python 逐位相同；修复回放压缩基准、同分钟时间戳铺开、redis-rs 500 ms 超时、离线判定抽样。RisingWave Redis sink 上游反馈已提交（#27037 评论、#28364）；审查核对原始输出：IBM 回放修复前实际 2792.6/s、修复后 999.6/s，归档 `/mnt/nas/rustdatalake/T33/datasets-followup` | [#37](https://github.com/zkidp/rustdatalake/pull/37) `fa1c676`、[#43](https://github.com/zkidp/rustdatalake/pull/43) `5c277f8` | [T33](reports/T33.md) |
| T34 | 已合并：RisingWave v3.1.2 三组 `r-direct-default`/`r-direct-tuned`/`r-redis`，W1/W2 一致性与离线判定 MATCH（含 Sparkov、IBM AML 回放，告警外层 GROUP BY 修复重复键）；rdl-dev2 单物理核冒烟：`r-direct-default` 点查扇出 256 vnode 约 7 TPS，`r-direct-tuned`（单 vnode 索引视图）约 274 TPS，`r-redis` 500/1000 TPS 稳定但新鲜度 p50 约 1.4 s（Redis sink 按 checkpoint 写出，250 ms × 4）。上游草稿：IndexSelectionRule 忽略分布键（待发）。原始输出 `/mnt/nas/rustdatalake/T34/` | [#44](https://github.com/zkidp/rustdatalake/pull/44) `2ec10e3` | [T34](reports/T34.md) |
| T35 | 已合并：Spark 4.1.4 三组 `j-default`/`j-tuned`/`j-tuned-kafka`（`flatMapGroupsWithState` 精确去重与首次告警），W1/W2 一致性与离线判定 MATCH（含 Sparkov、IBM AML 回放）；rdl-dev3 冒烟：`j-tuned` 新鲜度 p50 约 0.8–1.1 s（约 1.5 倍微批耗时），`j-default` 微批 16 s、新鲜度 p50 约 21 s。RTM 4.1 只支持无状态，不纳入。原始输出 `/mnt/nas/rustdatalake/T35/` | [#42](https://github.com/zkidp/rustdatalake/pull/42) `44a0d51` | [T35](reports/T35.md) |
| T36 | 已合并：Flink 2.3.1 + Kafka 连接器 5.1.0-2.3 + Iceberg 1.12.0（HMS 3.1.3），`f-default`/`f-tuned`/`f-tuned-kafka` 三组 W1、W2 一致性与离线判定全部 MATCH（rdl-dev3 冒烟 500–2000 档，Sparkov、IBM AML 回放）；新增 `rdl-dev3.toml` profile 与 Flink REST 指标采样。审查：原始输出未保留，协调者在 rdl-dev3 独立复跑 `f-tuned` W1/W2 @500 确认 MATCH 且数字一致（归档 `/mnt/nas/rustdatalake/T36/t36-verify`）；告警用 `AT_LEAST_ONCE`，T37 若有作业恢复需单独标注。上游草稿：Iceberg Flink 2.x Hive 连接器文档 404（待发） | [#40](https://github.com/zkidp/rustdatalake/pull/40) `def871c` | [T36](reports/T36.md) |
| T37 | 已合并：rdl-dev3（8 vCPU，被测栈 2 物理核）9 组 × W1/W2 逐档正式运行，可持续档全部 MATCH。W1 最高可持续：f-tuned / f-tuned-kafka 2000，f-default / j-tuned 1000，r-redis / j-tuned-kafka 500，r-direct-tuned / r-direct-default / j-default 0；W2：Flink 和 Spark 的 tuned 组 5000，r-redis / r-direct-tuned 1000。R 栈瓶颈是 RustFS 768m 内存（OOM），不是 RisingWave 状态缓存（修订 3）；总预算 6144 MiB 不变、RustFS 调到 1152m 后 r-redis W1 1000 新鲜度 p99 0.39 秒达标，W2 2000 仍积压（修订 2，敏感性对照，不替换正式表）。冷启动 R 37–43 s / J 36–37 s / F 58–60 s，空闲内存 R 0.67–0.81 GiB / J 1.6–2.0 / F 2.1–2.6。Spark、Flink 落湖修复后补跑全部 MATCH；f-tuned-kafka W1 5000 Redis 拒连原因未确认。上游草稿：RustFS 768 MiB OOM（作为 #9145 数据补充，待发）。原始输出 `/mnt/nas/rustdatalake/T37/`（2,713 个文件） | [#51](https://github.com/zkidp/rustdatalake/pull/51) `01484fe` | [T37](reports/T37.md) |
| T38 | 已合并：根因是 `ParallelIcebergScanExec` 不报统计信息，hash join 构建侧落在事实表；补上行数、字节数和列 min/max/null_count 后，SF10 三组 R/M 全部 84/84 MATCH、无 OOM、无落盘。SF10 热作业 R default 155.1 s（J tuned 的 0.32 倍，CPU 0.23 倍，峰值内存 0.28 倍），M 139.5 s；`r/joins`（Fair 0.6、4 分区）206.9 s，不建议设为 `rdl sql` 默认。DataFusion hash-join 落盘评论草稿撤下；`FairSpillPool` 用满时 RepartitionExec 死锁对应 datafusion#24883（56.0.0 修复），建议另开卡升级 DataFusion 56 | [#36](https://github.com/zkidp/rustdatalake/pull/36) `78ff036` | [T38](reports/T38.md) |
| E（企业对标） | 设计已写（[ENTERPRISE.md](ENTERPRISE.md)，2026-12-10），待开发者确定云与区域、账号与预算、是否公开等 7 项；T39 不需要账号 | — | — |
| T39 | 已合并：新 crate `rdl-catalog` 统一 `rdl-sql`/`rdl-loader` 连接；`RDL_CATALOG_KIND=rest` 支持任意 Iceberg REST catalog（OAuth2/token/请求头、凭据下发不改写地址），`local` 模式逐项不变（完整 `it_e2e` 通过）；启用 ADLS、GCS（GCS 模拟器通过，ADLS 留 T40）；凭据全程脱敏；`it_catalog_rest`（Polaris OAuth2 + Lakekeeper rest）通过；二进制 +3.8 MiB（strip 后）。SigV4：上游 #3092/#2660 在审，0.11 可用 `AuthManager` 临时实现，路线待定。上游：rustfs#10245 已提交，iceberg-rust#1236 评论草稿待发 | [#35](https://github.com/zkidp/rustdatalake/pull/35) `3c028a1` | [T39](reports/T39.md) |
| T19 | 已合并（分帧解析；60 次 Q21 未复现，J 栈双配置 132/132 MATCH） | [#16](https://github.com/zkidp/rustdatalake/pull/16) | [T19](reports/T19.md) |
| T18 | 已合并（F1+F2 后 R 栈热轮中位数 143.5s → 22.4s） | [#10](https://github.com/zkidp/rustdatalake/pull/10) | [T18](reports/T18.md) |
| T27 | 已合并：`rdl migrate plan/run`（S3 源）、`rdl-migrate` crate、HMS 0.4 发现、可达文件复制与注册、续跑与增量同步；`it_migrate` 12 项在 rdl-dev 通过。审查后补：`--verify-checksums` 分段读取、分片上传单元测试、CI 子命令列表 | [#31](https://github.com/zkidp/rustdatalake/pull/31) `320397b` | [T27](reports/T27.md) |
| T28 | 已合并：`rdl migrate validate`（metadata / count / sample 三级，按映射比较）、`status`（只读，列出未完成分片上传）、`--allow-alternative-schemes`（重传 rdl 凭据，开发者决定）；修复 T27 读不了 gzip metadata.json 的缺陷；`it_migrate_validate` 8 项全过；lakekeeper#843 评论草稿待发 | [#34](https://github.com/zkidp/rustdatalake/pull/34) `d14e56e` | [T28](reports/T28.md) |
| T31 | 已合并：`plan --map-prefix`（最长前缀、按段匹配），改写 metadata.json / manifest / manifest list / position delete 并逐条读回检查，按 9 步顺序执行、带标记可续跑、`resync` 只改写新文件；读回检查中源 manifest 的 schema id 按 iceberg-rust#3635 语义取值（开发者选做法 1，上游发版后删除）；`it_migrate_rewrite` 11 项通过（含 Iceberg Java 读取），T27/T28 回归通过；原始输出 `/mnt/nas/rustdatalake/T31/` | [#38](https://github.com/zkidp/rustdatalake/pull/38) `a625409` | [T31](reports/T31.md) |
| T32 | 已合并：纯 Rust `hdfs-native` 0.15.1 作为 HDFS 源（HA nameservice、委托 token、只读 `Storage`），`--source-hdfs-conf-dir`，HDFS 表经映射改写迁到 S3；`it_migrate_hdfs` 11 项通过（80 MiB 单文件、HA 切换日志、双 NN 不可达 0.09 s 快速失败、续跑、resync、源 HDFS 只读），T27/T28/T31 回归通过，6 个平台编译通过；Kerberos token 路径未端到端验证（无 KDC，README 给手动步骤）；绕过 `read_range` 越界 panic。原始输出 `/mnt/nas/rustdatalake/T32/4557ac7/` | [#47](https://github.com/zkidp/rustdatalake/pull/47) `4d66716` | [T32](reports/T32.md) |
| T46 | 已写卡，待派发（2026-12-12） | `task/T46-erp-probe` |  |
| T52 | 已写卡，待派发（2026-12-13） | `task/T52-ingest-probe` |  |
| T56 | 已写卡，待开发者确认 3 个问题后派发（2026-12-13） | `task/T56-showcase-site` |  |

## 目标仓库结构

```
rustdatalake/
├── AGENTS.md
├── Cargo.toml                # workspace
├── rust-toolchain.toml
├── versions.lock             # 镜像 digest 与关键 crate 版本（T02）
├── crates/
│   ├── rdl-cli/              # 二进制 rustdatalake 与 rdl
│   ├── rdl-common/           # 配置、.env、HTTP/S3 客户端、错误类型
│   ├── rdl-init/             # 幂等初始化
│   ├── rdl-sql/              # DataFusion + iceberg-rust
│   ├── rdl-loader/           # 数据生成与 Iceberg 写入
│   ├── rdl-migrate/          # v1.1 迁移工具（T27、T28、T31、T32）
│   └── rdl-bench/            # 基准框架
├── deploy/
│   ├── compose.yaml          # 常驻服务
│   ├── compose.risingwave.yaml
│   ├── compose.arroyo.yaml
│   ├── compose.compaction.yaml
│   └── gcp/                  # 云上基准脚本（T16）
├── bench/
│   ├── stacks/{j,m}/         # 基线栈
│   └── queries/tpch/         # 22 条查询与参考答案
├── results/                  # 基准结果（T15、T17）
└── docs/
    ├── DESIGN.md  PLAN.md  research.md  MIGRATION.md
    ├── tasks/                # 任务卡
    └── reports/              # 每张卡完成后的报告
```
