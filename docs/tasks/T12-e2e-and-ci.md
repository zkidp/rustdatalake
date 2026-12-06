# T12 端到端与 CI（闸门 G2）

- **里程碑：** M4
- **前置任务：** T08、T09、T11（T10 已推迟到 v1.1，不在本任务范围内）
- **范围：** `crates/rdl-init` 中的冒烟检查步骤、`.github/workflows/`、`README.md`、`crates/rdl-cli/tests/it_e2e.rs`。

## 目标

`rdl up --stream risingwave --compaction --seed tpch-sf1` 一条命令走完全部流程，最后打印"就绪"。CI 在干净环境里自动验证这条命令。

## 要求

1. **冒烟检查**（步骤 8）：
   - `demo.lineitem` 的行数等于 6,001,215；
   - 每张已启用的流表都有快照，并且最新快照的时间不早于当前时间减 3 分钟；
   - 启用了 compaction 时，确认守护进程存活。
   三项全部通过才打印"就绪"，以及从开始执行到就绪的总耗时。
2. **CI**：
   - 在 `it` job 里跑 `it_e2e`，使用 ubuntu-latest 的 Docker。SF1 的数据生成可能较慢；如果太慢，CI 用 `--seed tpch-sf0.1`（需要 T07 支持 0.1，没有的话在这里补上），本机仍然用 SF1。
   - CI 的超时设为 30 分钟。
   - 失败时上传各容器日志作为构件。
3. **README 快速开始**：
   - 前置条件：Docker、16 GB 内存、Rust 工具链；
   - 安装方式：`cargo install --path crates/rdl-cli`；
   - `rdl up` 示例和三条示例查询；
   - 清理方法；
   - 写明鉴权已关闭，仅限开发环境使用。
   命令以 PowerShell 和 bash 两种写法给出。

4. **Arroyo 推迟的处理**：`rdl up --stream arroyo` 和 `--stream both` 立即以退出码 2 失败，提示"Arroyo 推迟到 v1.1，见 docs/reports/T10.md"，不要启动任何容器。README 的组件列表里同样注明。
5. **CI 只跑快速集成测试**：
   - 现在 `it` job 执行 `cargo test -- --ignored`，会把调查用的 `it_scan_perf`（约 15 分钟）和 `it_stream_rw` 的 10 分钟浸泡测试也跑进去。
   - 改为：CI 跳过 `it_scan_perf`；`it_stream_rw` 在 CI 中用较短的运行时长（例如通过环境变量把浸泡时间缩到 3 分钟，仍要求快照数随时间增长），完整的 10 分钟版本只在 `rdl-dev` 上手动运行。
   - 在 AGENTS.md 中写明哪些测试只在 `rdl-dev` 上手动运行。

## 验收

- 本机执行完整命令，从开始到就绪的耗时记入报告。**G2 要求不超过 5 分钟（不含首次拉取镜像）。**
- CI 的 `it` job 通过。附上运行链接。
- 第二次执行 `rdl up` 时不会重复灌数，也不会重复创建作业。

## 停止规则

- 就绪时间超过 5 分钟：不要为了达标而跳过任何步骤。列出各步骤的耗时，停下上报。
- CI 出现偶发失败：不要加重试来掩盖，先定位原因。
