# T25 发布流水线：预编译包与 compactor 镜像

- **里程碑：** M7（v1.0 发布）
- **前置任务：** 无（可与 T26 并行）
- **范围：**
  - `.github/workflows/release.yml`（新增）；
  - `deploy/compose.compaction.yaml`、`crates/rdl-cli/src/compaction.rs`、`crates/rdl-cli/src/lifecycle.rs` 中选择 compactor 镜像的部分；
  - `crates/rdl-common/src/project.rs` 中读取镜像清单的部分（如需要）；
  - `crates/rdl-cli/src/main.rs` 的 `Cli` 结构体：补上 `#[command(version)]`。T26 发现 `rdl --version` 目前报错 `unexpected argument '--version'`，而本卡的冒烟步骤要用它；
  - 相关单元测试；
  - `docs/RELEASE.md`（新增）、`docs/reports/T25.md`。
- **性质：** 新增发布工作流，修改 compactor 镜像的来源。不改动任何查询、写入、基准测量代码，不改动 `versions.lock` 中已有的条目。

## 背景

v1.0 要让用户不装 Rust、不在本机编译就能用起来。现在有两个障碍：

1. **CLI 只能从源码安装**（`cargo install --path crates/rdl-cli`）。
2. **首次启用 `--compaction` 要在本机构建 `rdl-compactor:local` 镜像**，需要 15–46 分钟。

另外，`rdl` 运行时要找到包含 `deploy/compose.yaml` 的项目目录（`crates/rdl-cli/src/lifecycle.rs` 的 `project_root`），还会读 `versions.lock` 等文件。所以只发一个二进制不够，必须连同运行所需的文件一起打包。

开发者已确定：

- 预编译包覆盖 Linux x86_64、Linux arm64、Windows x86_64、macOS（arm64 必须有；x86_64 视 runner 而定，见下文）；
- compactor 镜像发布到 GHCR（`ghcr.io/zkidp/rdl-compactor`），支持 `linux/amd64` 和 `linux/arm64`。

## 第 1 步：确定运行所需的文件

找出 `rdl` 各子命令运行时从项目目录读取的全部文件和目录，例如 `deploy/`、`versions.lock`、`bench/` 下的查询与配置，以及参考答案（如有）。在报告中列出清单，并逐项注明依据（读取它的源码位置）。

不需要打进包的：`compactor/` 源码（改用 GHCR 镜像后用户不再需要它）、`docs/`、`results/`、测试代码。

## 第 2 步：预编译包

新增 `.github/workflows/release.yml`。

**触发方式：**

- 推送 `v*` 标签：构建全部平台，创建**草稿** Release 并上传附件。由开发者检查后手动发布，工作流不得自动发布正式 Release。
- `workflow_dispatch`：手动触发。输入一个 `publish` 开关，默认关闭；关闭时只构建并上传为工作流 artifact，不创建 Release，也不推送镜像，用于演练。注意 GitHub 只允许手动触发已在默认分支上的工作流，所以合并前无法用它演练。
- `pull_request`：只在改动了 `.github/workflows/release.yml` 或 `compactor/**` 时触发，行为与 `publish` 关闭时相同。本卡的 PR 靠它完成演练。

**构建矩阵：**

| 目标 | runner | 包格式 |
| --- | --- | --- |
| `x86_64-unknown-linux-gnu` | `ubuntu-22.04`（glibc 2.35，兼容面较广） | `.tar.gz` |
| `aarch64-unknown-linux-gnu` | `ubuntu-22.04-arm`（原生 arm64） | `.tar.gz` |
| `x86_64-pc-windows-msvc` | `windows-latest` | `.zip` |
| `aarch64-apple-darwin` | `macos-latest` | `.tar.gz` |
| `x86_64-apple-darwin` | 有可用的 Intel runner 就原生构建，否则在 arm64 runner 上交叉编译 | `.tar.gz` |

- 如果 `x86_64-apple-darwin` 两种方式都失败：停下汇报，不要为此改依赖。v1.0 可以只提供 macOS arm64，由开发者决定。
- Windows 用 MSVC 目标（GitHub runner 上的标准工具链），与开发者本机的 windows-gnu 不同；报告中写明。

**包内容与命名：**

- 文件名：`rustdatalake-<版本>-<目标>.<扩展名>`，例如 `rustdatalake-1.0.0-x86_64-unknown-linux-gnu.tar.gz`。
- 解压后得到目录 `rustdatalake-<版本>/`，内含：
  - `rustdatalake` 和 `rdl` 两个二进制（Windows 为 `.exe`）；
  - 第 1 步清单中的全部文件，保持原有相对路径；
  - `LICENSE`、`NOTICE`、`README.md`。
- 在这个目录内直接运行 `rdl up` 就能工作，不需要克隆仓库。
- 另附 `SHA256SUMS`，列出全部包的 SHA-256。

**工作流规范：**

- 与 `ci.yml` 一致，所有 action 固定到完整 commit SHA，并在行尾注释版本号。
- 顶层 `permissions: contents: read`。只在创建 Release 的 job 上授予 `contents: write`，只在推送镜像的 job 上授予 `packages: write`。
- 不引入需要额外密钥的服务，只用 `GITHUB_TOKEN`。

## 第 3 步：compactor 镜像发布到 GHCR

在同一个工作流中新增镜像 job：

- 构建 `compactor/Dockerfile`，产出 `linux/amd64` 和 `linux/arm64` 多架构镜像。两个架构各在原生 runner 上构建（`ubuntu-22.04` 和 `ubuntu-22.04-arm`），再合并成一个 manifest list，不要用 QEMU 模拟构建 arm64。
- 基础镜像沿用 `versions.lock` 中的 `compactor_builder` 和 `compactor_runtime`，通过构建参数传入，与现有 compose 构建方式一致。
- 推送为 `ghcr.io/zkidp/rdl-compactor:<版本>`。只在打标签或 `publish` 开启时推送。
- 在 job 摘要中输出推送后的 manifest list digest。

## 第 4 步：`rdl` 改用预构建镜像

- 在 `versions.lock` 的 `[images]` 中新增 `rdl_compactor` 条目，格式与其他镜像相同（`仓库:标签@sha256:digest`）。**本卡不填真实 digest。**
  - 镜像要等合并后首次发布才有 digest。发布后由开发者或后续小 PR 填入，见第 5 步。
  - 本卡合并时，这一条目先**注释掉**，并写明填写方法。
- `rdl up --compaction` 与 `rdl compact` 的行为：
  - `versions.lock` 中有 `rdl_compactor`：用这个镜像，按 digest 拉取，不再在本机构建。
  - 没有这一条目，或设置了环境变量 `RDL_COMPACTOR_BUILD=local`：保持现有的本机构建 `rdl-compactor:local`。
  - `rdl-dev` 上依赖 `rdl-compactor:local` 的集成测试照常可用。
- 补单元测试，覆盖三种情况：条目存在、条目缺失、`RDL_COMPACTOR_BUILD=local` 覆盖。

## 第 5 步：发布流程文档

新增 `docs/RELEASE.md`，写给开发者，按顺序列出发布 v1.0.0 的步骤：

1. 手动触发 `release.yml`（`publish` 开启，版本号填 `1.0.0`），推送 compactor 镜像，记下 digest。
2. 在 GHCR 上把 `rdl-compactor` 包设为公开。首次推送的包默认私有，用户会拉取失败。
3. 在 `versions.lock` 填入 `rdl_compactor` 的 digest，开 PR 合并。
4. 在干净环境验证 G2：从发布包解压，首次运行 `rdl up --stream risingwave --compaction --seed tpch-sf1`，到"就绪"不超过 5 分钟。
5. 打 `v1.0.0` 标签，检查草稿 Release 的附件和 `SHA256SUMS`，再手动发布。

其中需要开发者本人操作的步骤（改 GHCR 可见性、发布 Release）要标明。

## 验收

| 验收项 | 命令或方法 | 通过条件 |
| --- | --- | --- |
| 运行文件清单 | 第 1 步 | 报告列出清单和依据 |
| 演练构建 | 本卡 PR 触发的 `release.yml`（`pull_request`，不发布） | 全部平台 artifact 生成；报告附运行链接和各包大小 |
| Linux 包可用 | 在 `rdl-dev` 上把 x86_64 包解压到空目录，在 Docker 锁内运行 `rdl up --stream risingwave --seed tpch-sf1`，再 `rdl down -v` | 打印"就绪"；报告写明耗时 |
| Windows、macOS 包可用 | 在对应 runner 上解压后运行 `rdl --version` 和 `rdl --help`（工作流内的冒烟步骤） | 退出码 0 |
| 镜像构建 | 演练中构建两个架构的 compactor 镜像（不推送） | 两个架构都构建成功；报告写明各自耗时 |
| 镜像选择逻辑 | `cargo test -p rdl-cli`（含新增单元测试） | 通过 |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 改动范围 | `git diff --stat main` | 只改动本卡“范围”中列出的文件 |

## 停止规则

- 不许在本卡中推送镜像到 GHCR、创建 Release 或推送标签；只做不发布的演练。
- 不许改动 `versions.lock` 中已有的条目。
- 需要新增仓库密钥、修改仓库设置，或需要 `GITHUB_TOKEN` 以外的凭据：停止并询问。
- 某个平台因依赖问题无法编译（例如 C 依赖在 MSVC 或 macOS 上失败）：停止并汇报失败的 crate 和错误，不要为此更换依赖。
- 演练中 compactor 镜像单个架构的构建超过 60 分钟：停止，汇报耗时，由开发者决定是否接受。

## 交付

- PR：分支 `task/T25-release-pipeline`。
- 报告：`docs/reports/T25.md`，按 `docs/tasks/_REPORT_TEMPLATE.md` 编写，包含运行文件清单、演练运行链接、各平台包大小、Linux 包实测结果、镜像构建耗时。
