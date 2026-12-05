# T05 `rdl up` / `down` / `status`

- **里程碑：** M1
- **前置任务：** T04
- **范围：** `crates/rdl-cli`（编排部分）、`crates/rdl-common`（`.env` 生成、`versions.lock` 解析）、`crates/rdl-cli/tests/it_compose.rs`（只改为复用 `rdl-common` 的解析和凭据生成）。

## 目标

用户只需要一条 `rdl up` 就能拉起服务并完成初始化。`rdl status` 用来查看状态，`rdl down` 用来清理。

## 要求

1. **`.env` 生成：**
   - 位置固定为 **`deploy/.env`**。T03 的 compose 以 `-f deploy/compose.yaml` 启动，默认就从这里读取。键名与 `deploy/.env.example` 完全一致。
   - 文件不存在时就生成一个。密码用 `rand` 的 CSPRNG 生成：Postgres 密码只用十六进制字符，避免连接 URL 里出现特殊字符，其他凭据用 32 位字母数字。
   - 镜像 digest 从 `versions.lock` 读取。在 `rdl-common` 里用 `toml` crate 实现一个 `VersionsLock` 解析器，替换 T03 测试里逐行匹配的写法。
   - 已经存在的 `.env` 绝不覆盖；缺少的键要补齐，并打印出补了哪些键。
   - Unix 上把文件权限设为 0600。
   - T03 的 `it_compose` 测试改为复用这里的解析器和凭据生成，不再依赖外部的 `openssl` 命令。
2. **定位项目目录：** 从当前目录向上查找 `deploy/compose.yaml`；也可以通过 `--project-dir` 指定。
   - T04 的 `Config::from_env()` 目前读取的是相对**当前目录**的 `deploy/.env`。T05 要给 `rdl-common` 加一个 `Config::from_project(root)`，让所有子命令都用定位到的项目根来读配置，这样在子目录里执行 `rdl init` 也能找到 `.env`。`RDL_ENV_FILE` 覆盖机制保持不变。
   - T04 的健康等待超时固定为 120 秒。T05 在 `up` 和 `init` 上加 `--timeout <秒>` 参数，默认仍为 120 秒。
3. **`rdl up` 的参数：**
   - `--stream risingwave|arroyo|both`：额外加载对应的 compose 文件，这些文件由 T09 和 T10 提供。文件不存在时给出清楚的报错。
   - `--compaction`：加载 `compose.compaction.yaml`，由 T11 提供。
   - `--seed <dataset>`：调用 `rdl-loader`，由 T07 提供。还没实现时报"not implemented"。
   - 执行流程：`docker compose up -d --wait` → `rdl init` → 可选的 seed → 打印端点表。
4. 调用 `docker compose` 时用 `std::process::Command` 并把参数逐个传入，**不要拼接成 shell 字符串**。先检测 `docker compose version`，不可用时给出安装提示。
5. **`rdl status`：** 显示每个服务的状态（来自 `docker compose ps --format json`）、各端点、warehouse 是否存在，以及 `demo` 下的表数量。
6. **`rdl down [--volumes]`：** 带 `--volumes` 时先要求确认，输入 `y` 才执行；可以用 `--yes` 跳过确认。
7. 在 Windows 上也要能正常运行，路径一律用 `PathBuf`。

## 验收

- 在一个全新的克隆里执行 `rdl up`，生成 `.env`、服务健康、init 成功，并打印端点表；记录从执行到完成的耗时。
- 再执行一次 `rdl up`，`.env` 不变，init 显示 AlreadyExists。
- `rdl status` 输出正确。
- `rdl down --volumes --yes` 执行后，命名卷全部消失。
- 上面这些在 Windows 和 Linux 上都要验证；只验证了一个平台就在报告里写明。

## 停止规则

- `docker compose --wait` 在 Docker Desktop 上表现异常：退回到 `rdl-init` 自己的健康轮询，并在报告里说明。
