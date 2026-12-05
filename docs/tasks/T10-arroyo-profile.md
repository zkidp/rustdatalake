# T10 Arroyo 流写入 profile

- **里程碑：** M3
- **前置任务：** T05；还要求 G0 关于 Arroyo 的结论为"支持"
- **范围：** `deploy/compose.arroyo.yaml`、`deploy/sql/arroyo/*.sql`、`crates/rdl-init` 中新增的 Arroyo 步骤、`crates/rdl-cli/tests/it_stream_arroyo.rs`。

## 目标

执行 `rdl up --stream arroyo` 后，Arroyo 持续写入 `demo.orders_arroyo`。与 RisingWave 同时启用时，两者互不干扰。

## 要求

1. 部署 Arroyo 服务，镜像使用 `versions.lock` 中的 digest。检查点存放在 RustFS 的 `stream-state` 桶，路径前缀 `arroyo/`。
2. 管道 SQL 放在 `deploy/sql/arroyo/orders.sql`：使用内置测试数据源（impulse 或 datagen 类），字段与 `demo.orders_rw` 相同，写入 Iceberg 表 `demo.orders_arroyo`，提交间隔 60 秒。
3. 管道通过 Arroyo 的 REST API 创建，由 `rdl-init` 中的 `step_stream_arroyo` 用 `reqwest` 调用。这一步必须幂等：已存在同名管道时跳过。
4. `--stream both`：同时加载两个 profile，两者的端口和桶前缀不能冲突。

## 验收

- 与 T09 相同：持续运行 10 分钟，行数持续增长，快照数不少于 8，重启后能自动恢复。
- 执行 `rdl up --stream both` 后，两张表都在增长。还要把两者同时运行时的总内存记入报告。

## 停止规则

- G0 结论为 Arroyo 不支持 Iceberg REST，或者实际测试中无法写入：停下，并在报告中写明。v1 发布时不包含 Arroyo，本任务推迟到 v1.1。
