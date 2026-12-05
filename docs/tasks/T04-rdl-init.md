# T04 `rdl init`：幂等初始化

- **里程碑：** M1
- **前置任务：** T03
- **范围：** `crates/rdl-common`（配置、HTTP 客户端、S3 客户端）、`crates/rdl-init`、`crates/rdl-cli` 里 `init` 子命令的接线、`crates/rdl-cli/tests/it_init.rs`。

## 目标

实现 DESIGN.md 中"初始化步骤"的第 1 到第 4 步，要求可以重复执行，结果始终一致。

## 要求

1. `rdl-common::Config`：从 `.env` 和环境变量读取 endpoint 与凭据，提供 `from_env()`。字段包括 S3 endpoint、access key、secret、Lakekeeper URL、warehouse 名、namespace 名。
2. S3 客户端用 `aws-sdk-s3`，并设置 `force_path_style(true)`、自定义 endpoint 和 region `us-east-1`（RustFS 会忽略 region）。不要用 `object_store` 来建桶。
3. Lakekeeper 调用用 `reqwest` 加 serde 结构体。请求和响应结构体放在 `rdl-init::lakekeeper` 模块，字段以 T02 的 Q5 为准。
4. 四个步骤，每步都是 `async fn step_x(&Config) -> Result<StepOutcome>`，其中 `StepOutcome` 取值为 `Created`、`AlreadyExists` 或 `Verified`：
   1. 建桶 `lake` 和 `stream-state`。
   2. bootstrap，返回 409 视为 `AlreadyExists`。
   3. 建 warehouse `lake`。如果已存在，就 GET 它的配置逐字段比对；不一致时返回错误，并列出差异字段。**不要覆盖。**
   4. 建 namespace `demo`。
5. 等待健康状态的轮询：每 2 秒一次，最长 120 秒，可通过参数配置。超时后报告是哪个服务没有就绪。
6. CLI 输出：每步一行，格式为"✓/•/✗ 步骤名：结果"。失败时退出码为 1，并打印出错的步骤名和原因。

## 验收

- 单元测试：用 `wiremock` 模拟 Lakekeeper，覆盖三种情况：201、409，以及 warehouse 配置不一致。
- 集成测试 `it_init`（标 `#[ignore]`）：在全新的 compose 环境里连续执行 3 次 `rdl init`，第一次全部是 Created，后两次全部是 AlreadyExists 或 Verified；最后通过 REST 确认 warehouse 和 namespace 都存在。
- 手动改掉 warehouse 的 endpoint 之后，`rdl init` 返回错误并列出差异字段。

## 停止规则

- Lakekeeper 的 API 字段和 T02 的结论不一致：以实际行为为准，同时更新 `docs/research.md`，并在报告里写明。
- RustFS 不支持 Lakekeeper 所需的凭证下发方式：停下上报，不要关闭凭证下发了事。
