# T11 接入 iceberg-compaction

- **里程碑：** M4
- **前置任务：** T09（已合并；T10 推迟到 v1.1）
- **范围：** `compactor/`（新建，独立的 Cargo 项目，**不加入主 workspace**）、`deploy/compose.compaction.yaml`、`crates/rdl-cli` 中的 `compact` 子命令与 `up --compaction` 联动、`crates/rdl-cli/tests/it_compaction.rs`。

## 目标

`rdl up --compaction` 会定时合并 `demo.orders_*` 的小文件；`rdl compact <table>` 可以立即合并一次。合并过程不能丢数据，也不能与流写入发生冲突。

## 要求

1. 接入方式按 T02 Q8 的结论（`docs/research.md` Q8）：iceberg-compaction 是纯库，但依赖 `risingwavelabs/iceberg-rust` fork 和 nightly 工具链，**不能加入主 workspace**。
   - 在仓库根目录新建独立 Cargo 项目 `compactor/`：自带 `Cargo.toml`、`Cargo.lock` 和 `rust-toolchain.toml`（工具链与上游仓库锁定的 nightly 一致），通过 git 依赖固定到 `versions.lock` 中 `iceberg-compaction-core` 的 rev。产出二进制 `rdl-compactor`，提供两种模式：`run-once --table <ns.table>` 与 `daemon`。
   - 用 `compactor/Dockerfile` 多阶段构建镜像，构建阶段与运行阶段的基础镜像都固定 digest，并加入 `versions.lock`。compaction profile 在 compose 中用 `build:` 引用它。**不要推送镜像到任何镜像仓库**，发布方式由开发者在 T17 决定。
   - 主 workspace 中的 `rdl compact <table>` 通过 `docker compose run --rm compactor run-once --table <table>` 调用，`rdl` 本身不依赖 iceberg-compaction。
   - 首次构建镜像的耗时记入报告（G2 的 5 分钟不含首次拉取或构建镜像，但要让开发者知道这个数字）。
   - 凭据：先试 Lakekeeper 下发的 STS 临时凭据（与 T06、T09 一致）。fork 版 iceberg-rust 如果和 Arroyo 一样不能正确处理 `s3.session-token`，可以改用 client-managed 方式加 `.env` 中的 RustFS 凭据（与 T07 的加载器相同），并在报告中写明原因。
2. 配置项：目标文件大小（默认 128 MB）、触发阈值（小文件数达到 N 个时才合并，默认 N=20）、调度间隔（默认 10 分钟）、表名匹配模式（默认 `demo.orders_*`）。
3. 关闭重复合并：启用 compaction profile 时，对匹配到的 RisingWave 表关闭内置 Iceberg compaction（开关见 T09）。这个联动由 `rdl up` 负责，并要在日志中写明。
4. 冲突处理：合并提交遇到并发冲突时，按 iceberg-rust 的提交重试语义重试，最多 3 次；仍然失败的放到下一个周期处理。每次冲突都要记录日志。

## 验收

- 流表持续写入 30 分钟之后，执行一次 `rdl compact demo.orders_rw`，记录合并前后的数据文件数和行数。
- 通过标准（暂定）：
  - 文件数至少减少 80%；
  - 合并前后 `count(*)` 和 `sum(amount)` 完全一致（以合并提交那个快照为准）；
  - 合并期间流写入没有报错。
- 守护模式下连续运行 1 小时，没有出现失败的提交，并且文件数保持在阈值附近。

## 停止规则

- 出现数据丢失或行数不一致：立即停下上报，附上快照 ID 和日志。
- iceberg-compaction 无法对接 REST catalog：停下上报。不要换成 Spark 或 Trino 做合并。
- 需要修改主 workspace 的工具链或 `iceberg` 版本才能接入：停下上报。
