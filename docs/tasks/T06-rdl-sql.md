# T06 `rdl sql`：DataFusion SQL 终端

- **里程碑：** M2
- **前置任务：** T04
- **范围：** `crates/rdl-sql`，以及 `crates/rdl-cli` 中 `sql` 子命令的接线。

## 目标

`rdl sql` 打开一个交互式 SQL 终端，`rdl sql -e "<query>"` 执行单条查询。两者都已经连好 Lakekeeper，可以直接用 `demo.<table>` 查询。

## 要求

1. 用 `iceberg-catalog-rest` 连接 Lakekeeper（warehouse `lake`），再用 `iceberg-datafusion` 把 catalog 注册到 DataFusion 的 `SessionContext`。catalog 名为 `lake`，默认 schema 为 `demo`，所以 `SELECT * FROM lineitem` 和 `lake.demo.lineitem` 都能用。
2. 对 RustFS 的 S3 访问参数（endpoint、path-style、凭据）从 `rdl-common::Config` 读取。如果 Lakekeeper 下发了凭证，优先使用下发的凭证。
3. **交互模式：** 用 `rustyline`，支持历史记录（文件放在用户数据目录）和多行输入（以 `;` 结束）。支持三个元命令：`\d` 列出表、`\d <table>` 查看表结构、`\q` 退出。
4. **输出格式：** `-e` 模式下默认输出表格（`arrow::util::pretty`）；`--format csv|json` 可切换。
5. **计时：** 加 `--timing` 时，打印每条查询的执行耗时，并另外打印规划耗时。这部分会被 T14 复用，请把计时逻辑做成库函数 `rdl_sql::run_query(ctx, sql) -> QueryResult { batches, plan_ms, exec_ms }`。
6. 库 API：`rdl_sql::connect(&Config) -> SessionContext`，供 T08 和 T14 调用。

## 验收

- 在 T04 环境中，先用临时的测试代码通过 iceberg-rust 建一张小表并写入 3 行（这段测试代码放在 `crates/rdl-cli/tests/`），再执行 `rdl sql -e "select count(*) from demo.t"`，输出 3。
- 交互模式可以手动验证：`\d` 能列出这张表。
- 单元测试覆盖元命令解析和输出格式切换。

## 停止规则

- `iceberg-datafusion` 的版本和 `datafusion` 最新版不兼容：以 `versions.lock` 中锁定的兼容版本为准，不要升级 datafusion。
- 无法通过 REST catalog 读到表：停下上报，并附上最小复现。不要换成直接读 Parquet 文件。
