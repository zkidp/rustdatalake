# rustdatalake 发布流程（v1.0.0）

本文档面向项目维护者，按顺序列出发布 v1.0.0（及后续版本）的完整操作步骤。标注 **【开发者手动操作】** 的步骤必须由开发者本人执行，不由 CI 自动完成。

## 前置条件

- T25（发布流水线）与 T26（文档、CHANGELOG 与版本号 `1.0.0`）的 PR 已合并到 `main`。
- 本地已安装 `gh` CLI 并登录有仓库写权限的 GitHub 账号。
- 已确认 `main` 分支最近一次 CI（`check` 与 `it`）全部通过。

## 发布步骤

### 第 1 步：发布多架构 compactor 镜像到 GHCR

手动触发默认分支（`main`）上的 `release.yml`，开启 `publish` 并指定版本号 `1.0.0`：

```bash
gh workflow run release.yml --ref main -f publish=true -f version=1.0.0
```

也可以在 GitHub 网页端进入 **Actions → Release → Run workflow**，勾选 `publish = true`，`version` 填 `1.0.0`。

- 手动发布时 `version` 必须等于 `Cargo.toml` 的版本号，否则工作流会在 `prepare` 失败。该次运行会：
  - 在原生 `ubuntu-22.04`（`linux/amd64`）与 `ubuntu-22.04-arm`（`linux/arm64`）runner 上构建 `compactor/Dockerfile`；
  - 合并推送多架构 manifest list 到 `ghcr.io/zkidp/rdl-compactor:1.0.0`；
  - 构建 5 个平台的预编译包和 `SHA256SUMS` 并作为 workflow artifact 上传（不创建 GitHub Release）。
- 运行完成后，打开该次 workflow run 的 **Summary** 页面，在 **Published Compactor Image** 一节复制 manifest list digest 与完整固定引用：

  ```toml
  rdl_compactor = "ghcr.io/zkidp/rdl-compactor:1.0.0@sha256:<manifest-list-digest>"
  ```

### 第 2 步：【开发者手动操作】在 GHCR 上公开 `rdl-compactor` 包

GHCR 首次推送的容器镜像包默认是 **Private（私有）**，未登录用户执行 `rdl up --compaction` 会拉取失败（403/401）。

1. 打开 GitHub 账号（或组织）的 **Packages** 页面，找到 `rdl-compactor`。
2. 进入 **Package settings → Danger Zone → Change visibility**，将其改为 **Public**。
3. （可选）在 **Manage Actions access** 中确认仓库 `zkidp/rustdatalake` 具备 **Write** 权限，便于后续版本持续推送。
4. 在未登录 GHCR 的环境验证匿名拉取：

   ```bash
   docker pull "ghcr.io/zkidp/rdl-compactor:1.0.0@sha256:<manifest-list-digest>"
   ```

### 第 3 步：在 `versions.lock` 填入 `rdl_compactor` digest 并合并 PR

1. 从 `main` 切一个小分支（例如 `release/pin-compactor-v1.0.0`）。
2. 编辑 `versions.lock` 中 `[images]` 末尾被注释的 `rdl_compactor` 行，取消注释并填入第 1 步记录的真实引用：

   ```toml
   rdl_compactor = "ghcr.io/zkidp/rdl-compactor:1.0.0@sha256:<manifest-list-digest>"
   ```

3. 本地跑一次单元测试确认格式与解析通过：

   ```bash
   cargo test -p rdl-common -p rdl-cli
   ```

4. 提交并开 PR 合并到 `main`。

### 第 4 步：在干净环境验证 G2（≤ 5 分钟就绪）

合并第 3 步的 PR 后，先做一次不发布的演练触发（或在等待第 5 步草稿 Release 后直接下载草稿里的 Linux 包），拿到包含最新 `versions.lock` 的预编译包：

```bash
gh workflow run release.yml --ref main -f publish=false -f version=1.0.0
```

在干净的 Linux 环境（如 `rdl-dev`，先确认无残留容器/卷，且本地不预先保留 `rdl-compactor:local` 镜像）执行：

```bash
# 下载本次演练产出的 package-x86_64-unknown-linux-gnu artifact 后解压到空目录
mkdir -p /tmp/rdl-g2-verify
tar -xzf rustdatalake-1.0.0-x86_64-unknown-linux-gnu.tar.gz -C /tmp/rdl-g2-verify
cd /tmp/rdl-g2-verify/rustdatalake-1.0.0

# 验证 rdl 直接从 GHCR 按 digest 拉取 compactor 镜像，且总耗时 <= 5 分钟
./rdl up --stream risingwave --compaction --seed tpch-sf1
./rdl status
./rdl down --volumes --yes
```

在 `rdl-dev` 上执行时，请按 `AGENTS.md` 要求在 `/tmp/rdl-docker.lock` 排他锁内运行并在退出前清理。

通过条件：
- 未触发本机 `compactor/Dockerfile` 构建（解压目录内不含 `compactor/`）；
- 打印 `就绪（Ready in <秒数>s）`，总耗时不超过 300 秒（5 分钟）；
- `rdl down --volumes --yes` 清理干净。

### 第 5 步：【开发者手动操作】打 `v1.0.0` 标签并审阅后发布 Release

1. 同步本地 `main` 到包含第 3 步 PR 的最新提交，然后创建并推送标签：

   ```bash
   git checkout main
   git pull --ff-only
   git tag -a v1.0.0 -m "Release v1.0.0"
   git push origin v1.0.0
   ```

2. 等待由 `v1.0.0` 标签触发的 `Release` 工作流全部 job（`prepare`、`build-binaries`、`checksums`、`compactor-verify`、`release`）运行成功。
   - 工作流只会创建一个 **Draft（草稿）Release**，不会自动公开发布。
   - 标签触发**不会**重新构建或推送 compactor 镜像，只复用第 1 步发布、第 3 步固定的镜像。工作流会先做以下检查，任何一项不满足都会在 `prepare` 或 `compactor-verify` 失败，不创建 Release：
     - 标签版本号（去掉 `v`）等于 `Cargo.toml` 的 `[workspace.package].version`；
     - `versions.lock` 的 `rdl_compactor` 已取消注释，且以 `ghcr.io/zkidp/rdl-compactor:<版本号>@sha256:` 开头；
     - 不登录 GHCR 也能读取这个镜像，并且同时包含 `linux/amd64` 和 `linux/arm64`（第 2 步没把包设为公开时会在这里失败）。

3. **【开发者手动操作】检查草稿 Release 并手动发布：**
   - 打开 GitHub 仓库的 **Releases** 页面，进入 `v1.0.0` 草稿。
   - 核对附件清单完整（5 个平台预编译包 + `SHA256SUMS`）：
     - `rustdatalake-1.0.0-x86_64-unknown-linux-gnu.tar.gz`
     - `rustdatalake-1.0.0-aarch64-unknown-linux-gnu.tar.gz`
     - `rustdatalake-1.0.0-x86_64-pc-windows-msvc.zip`
     - `rustdatalake-1.0.0-aarch64-apple-darwin.tar.gz`
     - `rustdatalake-1.0.0-x86_64-apple-darwin.tar.gz`
     - `SHA256SUMS`
   - 下载任意包与 `SHA256SUMS` 核对校验和一致（`sha256sum -c SHA256SUMS --ignore-missing`）。
   - 审阅并按需补充 Release Notes（可参考 `CHANGELOG.md` 中 `1.0.0` 一节）。
   - 确认无误后点击 **Publish release** 正式发布。

## 日常演练与本地构建回退

- **发布前演练（不推送镜像、不建 Release）：**
  ```bash
  gh workflow run release.yml --ref main -f publish=false
  ```
- **强制本地构建 compactor（开发调试用）：**
  即使 `versions.lock` 已配置 `rdl_compactor`，在克隆仓库中设置环境变量即可回退到从 `compactor/Dockerfile` 本地构建 `rdl-compactor:local`：
  ```bash
  RDL_COMPACTOR_BUILD=local rdl up --compaction
  ```
