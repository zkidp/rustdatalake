# AGENTS.md — rustdatalake 开发代理须知

本文件写给执行开发的编码代理（Codex、Antigravity 等）。开工前完整读完本文件、`docs/DESIGN.md`、`docs/PLAN.md`，以及分配给你的那一张任务卡 `docs/tasks/Txx-*.md`。

## 项目一句话

rustdatalake 是一个零 JVM 的湖仓一键脚手架：RustFS（对象存储）+ Lakekeeper（Iceberg REST Catalog）+ DataFusion（批查询）+ RisingWave / Arroyo（流写入）+ iceberg-compaction（小文件合并），由一个 Rust CLI `rustdatalake`（别名 `rdl`）一条命令拉起、初始化、灌数、查询、跑基准。许可证 Apache-2.0。

## 工作方式

1. **一次只做一张任务卡。** 只改任务卡"范围"里列出的文件和目录；需要越界时先停下，在报告里说明。
2. **先看依赖。** 任务卡的"前置任务"没有完成（仓库里没有它的产出）就不要开工，直接报告。
3. **一个任务一个分支一个 PR。** 分支名 `task/Txx-<短名>`；提交信息用英文祈使句，例如 `T04: add idempotent warehouse bootstrap`。
4. **验收命令必须真的跑过。** 任务卡"验收"里的每条命令都要执行，把输出摘要贴进报告。跑不了的（例如没有 Docker）要明说"未验证"，不能写"应该能过"。
   - **报告里引用的每个运行结果都要留下原始输出**（结果目录、manifest、日志、HdrHistogram 等），并在报告里写明所在机器和路径，保留到 PR 合并之后；审查时会据此核对数字。`rdl-dev2`、`rdl-dev3` 上的结果在 PR 合并前归档到 `rdl-dev` 的 `/mnt/nas/rustdatalake/Txx/`。没有原始输出的数字视为未验证。
5. **遇到停止条件就停。** 任务卡里的"停止规则"优先于"把任务做完"。不要用以下方式绕过问题：
   - 把 RustFS 换成 MinIO、把 Lakekeeper 换成别的 catalog、把 DataFusion 换成 DuckDB/Spark（基准对照栈 `bench/stacks/` 里按设计使用的 MinIO、HMS、Spark 除外）；
   - 给失败的步骤加重试来掩盖失败；
   - 改写 TPC-H 查询文本让它能跑；
   - 降低任务卡里写明的通过标准。
6. **完成后按 `docs/tasks/_REPORT_TEMPLATE.md` 写报告**，放在 PR 描述里，同时保存为 `docs/reports/Txx.md`。

## 代码约定

- Rust edition 2024，工具链版本见 `rust-toolchain.toml`（T01 建立）。
- Cargo workspace，crate 都放在 `crates/` 下，命名 `rdl-*`；二进制名 `rustdatalake`，同时生成别名二进制 `rdl`（同一个 `main`）。
- 错误处理：库 crate 用 `thiserror`，二进制用 `anyhow`；非测试代码禁止 `unwrap()` / `expect()`（启动期常量除外，需注释原因）。
- 日志用 `tracing`；面向用户的输出走 CLI 层，不在库里 `println!`。
- 异步运行时统一 `tokio`。
- 依赖版本以 `versions.lock`（T02 产出）为准；新增依赖要在报告里说明理由。
- 每次提交前：`cargo fmt --all`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace`。
- 需要 Docker 的集成测试放在 `crates/rdl-cli/tests/`（如 `it_compose.rs`）下，需要的其他 crate 作为 `rdl-cli` 的 dev-dependencies 引入；根目录是虚拟 workspace，不要在根目录建 `tests/`，也不要用 `[[test]]` 指向包目录外的路径。测试都要标 `#[ignore]`，用 `cargo test -- --ignored` 运行；CI 中单独一个 job 跑。
- 项目自身代码全部用 Rust。不要新增 Python / Node / Go 脚本；compose 和 YAML 配置除外。shell 脚本只允许出现在 `deploy/gcp/`（云上基准的开机脚本）。唯一的例外：`bench/fraud/model/train.py`（T33，开发者 2026-12-10 批准），只在 `bench/fraud/model/Dockerfile` 构建的固定版本容器里运行，用来训练 XGBoost 模型；不要在别处新增 Python。

## 开发环境

- 开发者本机是 Windows 11，Rust 工具链为 `x86_64-pc-windows-gnu`，**没有 Docker**。所有需要 Docker 的操作（`docker compose`、`cargo test -- --ignored`）都通过 `ssh rdl-dev` 在开发服务器上执行，并在报告里注明是在哪台机器上跑的。CI 和云上基准在 Linux x86_64 上跑。代码和路径处理必须同时兼容 Windows 和 Linux。
- 某个依赖在 windows-gnu 上编译失败（常见于 aws-lc-rs 一类带 C 代码的 crate）时，不要为此更换依赖，可以改在 `rdl-dev` 上编译和测试，并在报告里说明。
- 仓库已用 `.gitattributes` 统一 LF 换行（T01 建立）。

### 开发服务器 `rdl-dev`

- 一台 Linux 开发服务器，用 SSH 别名访问：局域网内用 `ssh rdl-dev`，通过 Tailscale 用 `ssh rdl-dev-ts`。别名和密钥配置在开发者本机的 `~/.ssh/config` 里，使用密钥登录，不需要密码。
- 规格：Intel N100（4 个能效核，无超线程）、Ubuntu 22.04、15 GB 内存、根分区约 200 GB（多个任务共用，空间紧张）、Docker 29 + Compose v2、cgroup v2，账号已加入 `docker` 组。
- 用途：
  - 跑需要 Docker 的集成测试（`cargo test -- --ignored`）；
  - 跑 T15 本机阶段基准。这台机器能直接读 cgroup，采样比 Windows 上的 Docker Desktop 准。
- 工作目录按任务分开：`~/work/rustdatalake-Txx`，例如 `~/work/rustdatalake-T06`。在里面 `git clone` 一份，再切到自己的分支；不要用 scp 覆盖，也不要动其他任务的目录。
- **多个代理会同时使用这台服务器。** compose 的端口（9000、9001、8181）是固定的，同一时间只能有一套栈在运行。所有 Docker 操作都要在一把排他锁里完成，拿不到锁就等：
  ```sh
  ssh rdl-dev 'cd ~/work/rustdatalake-Txx && flock /tmp/rdl-docker.lock -c "cargo test -- --ignored; docker compose -f deploy/compose.yaml down -v"'
  ```
  锁里的最后一步必须是清理，保证释放锁时不留下任何容器或数据卷。不要在锁外启动 compose。
- **磁盘占用：** 每个任务目录的 `target` 可达 10–20 GB。在 `rdl-dev` 上编译时一律设 `CARGO_PROFILE_DEV_DEBUG=0`（release 构建不受影响）。动手编译前先看 `df -h ~`，剩余不足 25 GB 时停下上报，不要删别人的目录。任务的 PR 合并后，删掉自己目录下的 `target`。
- **NAS 冷存储 `/mnt/nas`：** 局域网 NAS 通过 SMB 挂在 `/mnt/nas`（约 6 TB 可用，千兆链路，写入约 110 MB/s；NAS 不在线时目录为空或不可访问，脚本要先检查 `mountpoint -q /mnt/nas`）。只放冷数据：原始数据集压缩包、跑完的 `results/` 归档、需要长期保留的日志。**不要**把 Docker 数据目录、cargo `target/`、基准的数据卷（RustFS、Postgres、Iceberg 仓库）或任何被计时的读写路径放到这里：网络 IO 会让测量失真，SMB 对 fsync 和文件锁的支持也不完整。每个任务的归档放在 `/mnt/nas/rustdatalake/Txx/` 下，不要动这个目录之外的内容。
- **编译缓存：** 这台机器编译很慢（主项目 release 构建 10–25 分钟）。如果 `command -v sccache` 有输出，编译时设 `RUSTC_WRAPPER=sccache` 和 `CARGO_INCREMENTAL=0`，让各任务共享已编译的依赖。**不要**让多个任务共用同一个 `CARGO_TARGET_DIR`：不同分支编出的 `rdl` 二进制同名，会互相覆盖。没装 sccache 时照常编译，不要自行安装。
- **同时开工的代理不超过 2 个。** 再多只会排队等锁和抢 CPU。长时间占锁的测试（10 分钟以上的浸泡测试、基准）在报告里写明占锁时长。
- **基准运行期间不要编译。** 开发者跑 `rdl bench`（如 T15）时会持有锁并占满 4 核；此时代理的编译会干扰测量结果。看到 `ps` 里有 `rdl bench` 在跑，就等它结束再编译。
- **长期保留的镜像：** `rdl-compactor:local` 冷构建约 46 分钟，跑完测试后保留，不要 `docker rmi`。
- **仅在 `rdl-dev` 上手动运行的集成测试：** CI 的 `it` job 只运行快速集成测试（总超时 30 分钟）。以下耗时较长或依赖 `rdl-compactor:local` 镜像的测试在 CI 中跳过或使用精简参数，完整验证仅在 `rdl-dev` 的 `/tmp/rdl-docker.lock` 锁内手动运行：
  - `it_scan_perf`、`it_scan_perf_before_after`（T18 扫描性能调查，约 15 分钟，CI 跳过）；
  - `it_compaction_run_once`（T11 单次合并 30 分钟浸泡，依赖 `rdl-compactor:local`，CI 跳过）；
  - `it_compaction_daemon`（T11 守护模式 1 小时连续合并，依赖 `rdl-compactor:local`，CI 跳过）；
  - 完整 10 分钟版 `it_stream_rw`（默认参数；CI 中通过 `RDL_IT_STREAM_RW_MINUTES=3` 与 `RDL_IT_STREAM_RW_INTERVAL_SECS=90` 缩短浸泡时长，仍要求快照数随时间严格增长）；
  - 完整版 `it_e2e`（默认 `rdl up --stream risingwave --compaction --seed tpch-sf1`，验证 G2 ≤ 5 分钟与 compaction 守护进程；CI 中通过 `RDL_IT_E2E_SEED=tpch-sf0.1` 与 `RDL_IT_E2E_COMPACTION=false` 运行快速冒烟）。
  - `it_migrate`（T27 迁移端到端测试：同时运行 J 栈和 R 栈，依赖 J 栈的 HMS/Spark 镜像，约 10–20 分钟，CI 跳过；须在仓库根目录的检出中运行，锁内最后清理 `docker compose -f bench/stacks/j/compose.yaml --profile seed down -v --remove-orphans` 和 `rdl down --volumes --yes`）。
  - `it_migrate_validate`（T28 迁移校验端到端测试：J 栈灌 TPC-H SF0.1 加 `s3a://` 表和 MoR 表，R 栈 `migrate plan/run/validate/status`，含 22 条 TPC-H 查询两侧比对和故障注入，依赖 J 栈的 HMS/Spark 镜像，CI 跳过；运行位置和锁内清理同 `it_migrate`）。
  - `it_fraud_ref`（T33 实时反欺诈基准公共部分端到端测试：`ref` 组、synthetic 数据源，W1 500 TPS × 60 秒、W2 1000 事件/秒 × 60 秒，约 5 分钟；只在 `rdl-dev2` 上运行，CI 跳过；锁内最后清理 `docker compose -p rdl-fraud -f bench/fraud/compose.yaml --profile redpanda --profile redis down -v --remove-orphans`）。
  - `it_catalog_rest`（T39 通用 Iceberg REST catalog 端到端测试：起 `deploy/compose.polaris.yaml` 的 Apache Polaris + RustFS 测试栈验证 OAuth2 写入/查询/`INSERT INTO`/错误 secret 报错不外泄，以及以 `rest` 模式连接现有 Lakekeeper 栈核对与 `local` 模式逐行一致，CI 跳过；锁内最后清理 Polaris 测试栈和本地栈容器与数据卷）。
  - `it_fraud_risingwave`（T34 实时反欺诈基准 R 栈端到端测试：`r-direct-default`、`r-direct-tuned`、`r-redis` 三组、synthetic 数据源，W1/W2 500 事件/秒一致性与离线判定校验，依赖 RisingWave/RustFS/Lakekeeper/rdl-compactor 镜像，约 15–20 分钟；只在 `rdl-dev2` 或 `rdl-dev3` 上运行，CI 跳过；锁内最后清理 `docker compose -p rdl-fraud -f bench/fraud/compose.yaml -f bench/fraud/groups/r-redis/compose.yaml --profile redpanda --profile redis down -v --remove-orphans`）。
  - `it_fraud_spark`（T35 Spark 实时反欺诈基线端到端测试：默认 `j-tuned` 组、synthetic 数据源 W1/W2 @ 500 TPS，可通过 `RDL_IT_FRAUD_SPARK_GROUPS` 跑全部三组；在 `rdl-dev2` 或 `rdl-dev3` 锁内运行，CI 跳过；锁内最后清理 `docker compose -p rdl-fraud -f bench/fraud/compose.yaml -f bench/fraud/groups/j-tuned/compose.yaml --profile redpanda --profile kafka --profile redis down -v --remove-orphans`）。
  - `it_fraud_flink`（T36 实时反欺诈基准 Flink 基线端到端测试：`f-default`、`f-tuned`、`f-tuned-kafka` 三个组的 W1/W2 一致性与离线判定校验，依赖自构建 Flink/HMS 镜像，CI 跳过；在 `rdl-dev3` 或 `rdl-dev2` 的 `/tmp/rdl-docker.lock` 锁内运行，锁内最后清理 `docker compose -p rdl-fraud -f bench/fraud/compose.yaml -f bench/fraud/groups/f-default/compose.yaml --profile redpanda --profile kafka --profile redis down -v --remove-orphans`）。
  - `it_migrate_rewrite`（T31 路径改写端到端测试：J 栈 7 张表，`--map-prefix s3://lake/hms-warehouse=s3://lake2/migrated`，含中断续跑、`resync`、Iceberg Java 读取改写后的表和 `rewrite_table_path` 调查，依赖 J 栈的 HMS/Spark 镜像，约 6 分钟；CI 跳过（`--skip it_migrate` 按子串匹配已覆盖它）；运行位置和锁内清理同 `it_migrate`）。
  - `it_migrate_hdfs`（T32 HDFS 源端到端测试：Hadoop 3.5.0 HA nameservice `rdlns`（`nn1` 不可达、`nn2` 真实 namenode）+ HMS 3.1.3 + Spark 4.1 写入 6 张表（含超过 64 MiB 的单文件表 `big`、MoR 表和 `legacy_hive`），R 栈 `--source-hdfs-conf-dir` + `--map-prefix hdfs://rdlns/warehouse=s3://lake/hdfs-migrated`，含 HA 切换与反例、中断续跑、`validate --level sample`、Iceberg Java 校验、`resync` 和源只读校验，CI 跳过（`--skip it_migrate` 已覆盖）；在 `rdl-dev` 的 `/tmp/rdl-docker.lock` 锁内运行，锁内最后清理 `docker compose -f crates/rdl-cli/tests/stacks/hdfs/compose.yaml down -v --remove-orphans` 和 `rdl down --volumes --yes`）。
  - `it_erp_probe`（T46 零售 ERP 可行性验证：Redpanda 8 分区灌 1,000 万行订单行变更（更新 10%、物理删除 1%、跨分区移动、重复、乱序），RisingWave v3.1.2 按主键物化最新状态后同时写 MoR、CoW 两张分区表，Spark（J 栈镜像，只读核对）与 `rdl sql` 逐行比对参考结果，对照表、分区裁剪、`rdl compact` 与 RisingWave Iceberg 合并（3a/3b/3c，含 10 分钟边写边合并）、`run_id` 重跑与杀进程；约 2 小时，CI 跳过；只在 `rdl-dev2` 的 `/tmp/rdl-docker.lock` 锁内运行，测试结束时自行清理，锁内最后再执行 `docker compose -p rdl-erp-probe down -v --remove-orphans`）。
- 跑完后执行 `rdl down --volumes --yes` 清理，不要长期占用资源；不要改动服务器的系统配置。
- **禁止**把服务器的 IP、主机名、用户名、密码或密钥写进仓库、日志、报告或 PR 描述。提到它时只写别名 `rdl-dev`。

### 开发机 `rdl-dev2`

- 第二台 Linux 测试机（2026-12-09 加入），用 SSH 别名 `ssh rdl-dev2` 访问，别名和密钥在开发者本机的 `~/.ssh/config` 里。
- 规格：GCP `n2-standard-4`（4 vCPU，即 2 核 4 线程，Intel Xeon 2.8 GHz）、Ubuntu 26.10、16 GB 内存、根分区约 96 GB，Docker 29 + Compose v2 + buildx，账号已加入 `docker` 组，Rust 工具链 `1.100.1`（含 rustfmt、clippy）。没有装 sccache。主项目 `cargo build --release -p rdl-cli` 冷编译约 23.5 分钟（2026-12-09 实测）。
- 用途：
  - **开发机**（开发者 2026-12-10 确定）：开发、编译、单元测试、集成测试和冒烟都可以在这里做；
  - **不跑正式结果**：正式结果在测试机 `rdl-dev3` 上跑（见下节），本机不升级规格；
  - `rdl-dev` 被长时间基准占用时，其他任务的集成测试也可以改在这里跑，报告里写明用的是哪台。
- 规则与 `rdl-dev` 相同：工作目录 `~/work/rustdatalake-Txx`，所有 Docker 操作在本机的 `flock /tmp/rdl-docker.lock` 内进行（两台机器的锁互相独立），锁内最后一步清理；编译设 `CARGO_PROFILE_DEV_DEBUG=0`；剩余空间不足 25 GB 时停下上报。
- **开发者下载的数据集放在 `~/datasets/` 下**，只读使用，不要修改、移动或提交进仓库。`rdl-dev2` 和 `rdl-dev3` 上的内容完全相同（2026-12-10 上传，两台逐文件 SHA-256 一致）：
  - `~/datasets/sparkov/`：`fraudTrain.csv`（`fd713920…3e75d`）、`fraudTest.csv`（`12d553ab…545f0`）；
  - `~/datasets/ibm-aml/`：IBM AML 的 HI-Small 与 HI-Medium 两组，各含 `_Trans.csv`、`_accounts.csv`、`_Patterns.txt`（`HI-Small_Trans.csv` `b19d39f5…c5b040`，`HI-Medium_Trans.csv` `3126afb8…a3d7ff5`）。LI-* 和 HI-Large、LI-Large（单个 CSV 约 17 GB）没有上传，需要时找开发者。
- 这是按小时计费的云主机，不要在上面留下长期运行的进程或容器。
- **禁止**把这台机器的 IP、主机名、用户名或密钥写进仓库、日志、报告或 PR 描述，只写别名 `rdl-dev2`。

### 测试机 `rdl-dev3`

- 第三台 Linux 机器（2026-12-10 加入），**临时使用，到 2026-12-20 为止**，之后会删除。用 SSH 别名 `ssh rdl-dev3` 访问。
- 规格：8 vCPU（AMD EPYC 7B13，4 个物理核 × 2 线程，`lscpu -e` 显示 vCPU `i` 与 `i+4` 是同一物理核）、32 GB 内存、根分区约 190 GB，Ubuntu 26.04，Docker 29 + Compose v2 + buildx，账号已加入 `docker` 组，Rust 工具链 `1.100.1`（含 rustfmt、clippy），没有装 sccache。
- 用途：
  - **测试机**（开发者 2026-12-10 确定）：T37（实时反欺诈）的**正式结果**、流批一体试跑等需要 8 vCPU 的测试在这里跑；开发和编译尽量放在 `rdl-dev2`，需要时也可在这里做集成测试；
  - CPU 划分按物理核：被测栈 `0,1,4,5`（2 个物理核），发生器、判定服务等压测侧 `2,3,6,7`（2 个物理核）。T33 profile 预留的 8 vCPU 划分正好是这个；
  - 这里的结果只与同一台机器上的结果比较，不与 `rdl-dev`（T29、T38）或 `rdl-dev2` 上的数字直接比较；
  - 派到这台机器的任务，卡里写 `rdl-dev` 或 `rdl-dev2` 的地方按 `rdl-dev3` 执行，报告里写明。
- 规则与 `rdl-dev2` 相同：工作目录 `~/work/rustdatalake-Txx`；所有 Docker 操作在本机 `flock /tmp/rdl-docker.lock` 内进行，锁内最后一步清理；编译设 `CARGO_PROFILE_DEV_DEBUG=0`；同时开工的代理不超过 2 个。
- 机器到期会被删除，上面不保留任何东西。正式结果的原始目录（含 manifest、HdrHistogram 日志、resources.csv）在 PR 合并前必须完整拷贝到 `rdl-dev` 的 `/mnt/nas/rustdatalake/Txx/`，报告里写明归档路径。机器删除后无法在同一规格上补跑，正式运行要一次跑全。
- **禁止**把这台机器的 IP、主机名、用户名或密钥写进仓库、日志、报告或 PR 描述，只写别名 `rdl-dev3`。

## 上游问题：一律起草 issue

本项目把发现的上游问题反馈回去，作为对开源社区的贡献。任何任务中，只要发现依赖项目（RustFS、Lakekeeper、iceberg-rust、DataFusion、RisingWave、Arroyo、iceberg-compaction、OpenDAL 等）的缺陷、性能问题、文档错误或缺失的功能，**即使已经在本项目里绕过去了，也必须起草一份上游 issue**。这是每张任务卡的默认交付物，不需要任务卡单独写明。

1. **先查重。** 用 `gh search issues`、`gh search prs` 或浏览上游仓库，查是否已有相同的 issue 或 PR，并查上游最新发布版本是否已经修复。已有相同 issue 的，不再新起草，改为起草一条评论，补充我们的复现和数据；已修复的，记录修复版本，在报告里建议升级。
2. **起草内容（英文）：**
   - 标题；
   - 摘要：一两句话说明问题和影响；
   - 环境：组件版本、镜像 digest、平台；
   - 最小复现：尽量不依赖 rustdatalake，能用几条命令或一段独立代码复现；
   - 期望行为和实际行为；
   - 数据或日志证据；
   - 怀疑的原因，附上游源码的文件和行号链接；
   - 修复建议。修复很小、很明确时，再附上补丁草稿，供开发者向上游提 PR。
3. **存放位置：** 每份草稿存为 `docs/upstream/<上游仓库名>-<短名>.md`，并在 `docs/upstream/README.md` 的跟踪表里加一行。任务报告的“未完成与后续”中列出本次新增的草稿。
4. **不许自行发布。** 代理不得在 GitHub、论坛、邮件列表等任何公开渠道发帖、评论或提 PR。草稿由开发者审阅后，用自己的账号提交，提交后在跟踪表里更新状态和链接。
5. **不写隐私信息。** 草稿里不出现服务器 IP、主机名、用户名、密钥和内部路径。机器只写规格，例如“4-core Intel N100, Ubuntu 22.04”。
6. 起草上游 issue 不能代替停止规则：本项目里的绕过方案仍要按任务卡执行，触发停止规则时照样停下上报。

## 安全与费用

- 不要把任何密钥、口令、`.env` 提交进仓库；默认凭据由 `rdl up` 首次运行时随机生成。
- **不要自行创建任何云资源，也不要花钱。** 云上基准（T16）的脚本由代理编写，由开发者本人执行；预算上限 20 美元。
- 不要关闭或绕过 CI 检查。

## 遇到设计没覆盖的情况

选最保守、最容易回滚的做法，并在报告"与设计不一致之处"里写明。涉及组件替换、通过标准变化、费用的事项一律先停下询问。
