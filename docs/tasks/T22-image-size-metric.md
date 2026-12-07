# T22 镜像体积口径修复

- **里程碑：** M6
- **前置任务：** 无（可与 T16 复跑、T17 第 2 阶段并行；T17 发布镜像体积前必须完成）
- **范围：** `crates/rdl-bench/src/manifest.rs`、`crates/rdl-bench/src/summary.rs`、`crates/rdl-bench/src/report.rs`、`crates/rdl-bench/src/runner.rs` 中与镜像体积相关的部分，相关单元测试，`docs/reports/T22.md`。
- **性质：** 先确认原因，再修改测量方法。不改动任何计时、内存、CPU 的测量代码。

## 背景

云上第 1 轮（GCP `c3-standard-8`，Ubuntu 26.04，Docker 29.10.1）记录的镜像体积，三套栈都约为本机 rdl-dev 读数的 2.6–2.8 倍。例如 J 栈本机 1841 MiB，云上 4725 MiB。两边用的是同一批固定 digest 的镜像（`versions.lock`），镜像内容完全相同。

现有做法（`manifest.rs` 的 `inspect_images`）是对每个镜像执行 `docker image inspect --format '{{.Id}}\t{{.Size}}'`，按镜像 ID 去重后求和。

云上机器 `docker info` 显示存储驱动为 `overlayfs`，说明新装的 Docker 29 默认启用了 containerd 镜像存储（containerd snapshotter）。rdl-dev 很可能还是传统的 `overlay2` 驱动。推测：两种存储后端下 `.Size` 的含义不同（例如 containerd 存储同时计入压缩后的内容和解压后的快照），所以读数不可比。**这只是推测，需要先用数据证实。**

镜像体积是项目对外宣传的指标之一（"R 栈比 J 栈轻多少"），口径必须与环境无关，并且能在不重跑基准的情况下补算已有结果。

## 第 1 步：确认原因

1. 记录 rdl-dev 的 `docker info --format '{{.Driver}} {{.ServerVersion}}'`，以及 `docker info` 中 `DriverStatus` 里是否有 `driver-type: io.containerd.snapshotter.v1`。
2. **不要修改 rdl-dev 的 Docker 守护进程配置**（它是多个代理共用的机器）。改用两个隔离的 `docker:29-dind` 容器做对照：一个默认配置，一个在 `daemon.json` 中设置 `"features": {"containerd-snapshotter": true}`（若默认已启用，则反过来设成 `false`）。两个容器都拉取 `versions.lock` 中 J、M、R 三套栈的全部运行时镜像。
3. 对每个镜像，在两种后端下分别记录：
   - `docker image inspect` 的 `.Size`；
   - `docker image ls` 的 SIZE（以及 containerd 存储下的 `DISK USAGE` / `CONTENT SIZE`，如果有）；
   - `docker system df -v` 中的数字；
   - 镜像清单（manifest）里 `linux/amd64` 平台全部层的压缩大小之和，加上 config 的大小。可用 `docker buildx imagetools inspect --raw <ref>` 取 index 和 manifest，也可以直接请求 registry API。
4. 在报告中列表对比，用数据说明 `.Size` 在两种后端下各自计入了什么，并核对云上 2.6–2.8 倍是否能被解释。
5. 用完后删除 dind 容器及其卷，并清理拉下来的镜像。

## 第 2 步：修改口径

主指标改为**压缩后的下载体积**：镜像清单中 `linux/amd64` 平台全部层的 `size` 之和，加上 config blob 的大小。理由：

- 它只取决于镜像 digest，与存储后端、文件系统和机器无关；
- 它对应用户实际要下载的字节数，便于对外解释；
- 已有结果的 `manifest.json` 中记录了每个镜像的固定 digest，可以离线补算。

具体要求：

1. 新增一个获取压缩体积的函数：输入镜像引用（带 digest），输出压缩体积。实现方式自选（registry API 或 `docker buildx imagetools inspect --raw`），但必须：
   - 对 multi-platform index 只取 `linux/amd64` 的 manifest；
   - 多个镜像共享的层只计一次，并在报告中说明是否去重。去重与否要在 `summary.csv` 的列说明里写清楚。
2. `manifest.json` 的每个镜像记录中同时保留：
   - 压缩体积（新的主指标）；
   - 原来的 `docker image inspect .Size`，改名为能看出含义的字段，例如 `local_store_size_bytes`；
   - 采集时的 Docker 存储驱动和版本（全局记录一次即可）。
3. `summary.csv` 的 `container_images_bytes` 和 `image_total_bytes` 改用压缩体积。如果需要保留旧口径，另起新列，不要复用旧列名。同步更新 `rdl bench report` 的图表标签和 `results/README.md` 中的口径说明（如有）。
4. 新增离线补算方式：给定一个已有的结果目录，根据其 `manifest.json` 中的镜像 digest 重新计算压缩体积，重写 `summary.csv` 中的镜像体积列，原文件备份为 `summary.orig.csv`。形式可以是新子命令（例如 `rdl bench backfill-image-sizes <dir>`）或 `rdl bench report` 的选项。只改镜像体积列，其他列逐字节不变。
5. `rdl` 二进制体积（`rdl_binary_bytes`）的口径不变。

## 验收

| 验收项 | 命令或方法 | 通过条件 |
| --- | --- | --- |
| 原因已证实 | 报告第 1 步的对比表 | 用数据说明两种后端下 `.Size` 的差异，云上倍数能被解释；若推测不成立，按停止规则处理 |
| 新口径与后端无关 | 在两个 dind 容器中分别计算三套栈的压缩体积 | 两边结果逐字节相同 |
| 单元测试 | `cargo test -p rdl-bench` | 覆盖 multi-platform index 选平台、层去重、补算时其他列不变 |
| 补算已有结果 | 对 rdl-dev 上 T15 第 2 次复跑的结果目录，以及本地 `results/cloud/gcp-manual-20261206/` 的副本运行补算 | 两者三套栈的镜像体积一致；其他列与原文件相同（`diff` 只出现镜像体积列） |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 改动范围 | `git diff --stat main` | 只改动本卡“范围”中列出的文件 |

## 停止规则

- 第 1 步的数据不支持"存储后端不同"这一推测：停止，不要修改口径，在报告中写清实际观察到的差异，等开发者决定。
- 需要修改 rdl-dev 的 Docker 守护进程配置、重启 Docker，或删除不是自己拉取的镜像：停止并询问。
- 需要访问 registry 的凭据（例如被限流或需要登录）：停止并询问，不要在仓库或日志中写入任何凭据。
- 不要修改 `results/` 下已提交的任何文件；补算只在副本上验证。
- 发现是 Docker 本身的问题（例如 `.Size` 的行为与官方文档不一致）：按 `AGENTS.md` 的“上游问题”一节起草 issue，放在 `docs/upstream/`，不要自行提交。

## 交付

- PR：分支 `task/T22-image-size-metric`。
- 报告：`docs/reports/T22.md`，按 `docs/tasks/_REPORT_TEMPLATE.md` 编写，必须包含第 1 步的对比表，以及补算后的三套栈镜像体积（本机与云上）。
