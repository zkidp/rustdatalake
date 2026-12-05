# T11 接入 iceberg-compaction

- **里程碑：** M4
- **前置任务：** T09 或 T10 至少完成一个
- **范围：** `deploy/compose.compaction.yaml`、`crates/rdl-cli` 中的 `compact` 子命令（如有需要，可新建 `crates/rdl-compact`）、`crates/rdl-cli/tests/it_compaction.rs`。

## 目标

`rdl up --compaction` 会定时合并 `demo.orders_*` 的小文件；`rdl compact <table>` 可以立即合并一次。合并过程不能丢数据，也不能与流写入发生冲突。

## 要求

1. 接入方式按 T02 Q8 的结论：
   - 如果 iceberg-compaction 是库，就在 `rdl` 中直接调用；定时调度作为 `rdl` 的一个长驻子命令 `rdl compact --daemon`，以容器形式运行在 compaction profile 里。
   - 如果它自带 CLI 或服务，就在 compose 里直接部署，`rdl compact` 通过它的接口触发合并。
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
- 如果 T10 已完成，`demo.orders_arroyo` 也要做同样的验证。

## 停止规则

- 出现数据丢失或行数不一致：立即停下上报，附上快照 ID 和日志。
- iceberg-compaction 无法对接 REST catalog：停下上报。不要换成 Spark 或 Trino 做合并。
