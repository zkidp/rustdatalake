# T03 基础 compose

- **里程碑：** M1
- **前置任务：** T01、T02
- **范围：** `deploy/compose.yaml`、`deploy/.env.example`、`crates/rdl-cli/tests/it_compose.rs`（集成测试）。

## 目标

用 compose 拉起常驻的三个服务（RustFS、Postgres、Lakekeeper），各自都有健康检查。这一步不做任何初始化。

## 要求

1. 镜像一律使用 `versions.lock` 里的 digest，通过 `.env` 中的变量引用，不在 compose 里写死。
2. 服务清单：
   - `rustfs`：暴露 9000 和 9001，数据放在命名卷，带健康检查。
   - `postgres`：数据放在命名卷。用 init 脚本建两个库：`lakekeeper` 和 `risingwave_meta`，后者留给 T09 使用。init 脚本用 SQL 文件，不要用 shell。
   - `lakekeeper-migrate`：一次性服务，执行 migrate。
   - `lakekeeper`：`depends_on` 需等待 migrate 成功完成，暴露 8181，带健康检查。
3. 所有凭据都来自 `.env`。`.env.example` 里只放占位值，并注明"由 `rdl up` 自动生成"。
4. 不要设置 `LAKEKEEPER__AUTHZ_BACKEND=allowall` 以外的鉴权方式；鉴权留到以后。但要在 compose 文件头写明"仅限开发环境，鉴权已关闭"。
5. 所有服务都在同一个自定义网络 `rdl` 上；容器之间用服务名访问。

## 验收

- 复制 `.env.example` 为 `.env` 并手动填入值后，`docker compose -f deploy/compose.yaml up -d` 能让所有服务在 120 秒内变为 healthy。
- 集成测试 `it_compose`（标 `#[ignore]`）依次做三件事：拉起服务、轮询直到健康、执行 down。在本机上至少跑通一次。
- `docker compose config` 输出里没有写死的密码。

## 停止规则

- RustFS 的健康检查或 path-style 访问有问题，在 2 天的工作量内解决不了：停下上报，并附上复现步骤。**不要换成 MinIO。**
