# T26 v1.0 文档与版本号

- **里程碑：** M7（v1.0 发布）
- **前置任务：** 无（可与 T25 并行；包名和镜像名按本卡写定的约定，不依赖 T25 的实现）
- **范围：** `README.md`、`README_ZH.md`（新增）、`CHANGELOG.md`（新增）、根目录 `Cargo.toml` 的 `version`、`Cargo.lock` 中随之变化的版本号、`docs/reports/T26.md`。
- **性质：** 只改文档和版本号。不改动任何代码逻辑、`versions.lock`、`deploy/`、`results/`。

## 背景

v1 的功能和基准都已完成（`docs/PLAN.md` 中 G0–G4 全部通过），结果发布在 `results/README.md`。现在的 `README.md` 以中文为主，只有开头一句英文，也没有展示基准结论。

开发者已确定：v1.0 的 `README.md` 改为**英文为主**，中文内容移到 `README_ZH.md`，两者内容保持一致。

## 第 1 步：英文 README

重写 `README.md`，顺序如下：

1. **一句话定位**，以及两个 README 之间的语言切换链接。
2. **基准结论表：** 只用 `results/README.md` 中已发布的数字，并链接过去，不得自行计算新数字或四舍五入成更好看的值。至少包括：
   - R 栈与 J 栈（tuned）在 SF1、SF10 上的速度比；
   - SF10 的 CPU 秒数；
   - 冷启动时间；
   - 镜像下载体积（压缩后）；
   - SF10 峰值内存。

   同时如实写出不利的结论，例如 R 栈比 M 栈慢 1.22–1.38 倍，原因见 [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059)，上游已在 [rustfs/rustfs#10124](https://github.com/rustfs/rustfs/pull/10124) 修复，待 RustFS 发版后复测。
3. **组件表：** 沿用现有内容，译成英文。
4. **前置条件。**
5. **快速开始：**
   - **方式一，下载预编译包（推荐）：** 从 GitHub Release 下载 `rustdatalake-<版本>-<目标>.tar.gz`（Windows 为 `.zip`），解压后进入 `rustdatalake-<版本>/` 目录运行 `rdl up ...`。目标包括 `x86_64-unknown-linux-gnu`、`aarch64-unknown-linux-gnu`、`x86_64-pc-windows-msvc`、`aarch64-apple-darwin`、`x86_64-apple-darwin`。附上用 `SHA256SUMS` 校验的命令（bash 与 PowerShell 各一条）。
   - **方式二，从源码安装：** 保留现有的 `cargo install` 说明。
   - 后续步骤（拉起、示例查询、清理）沿用现有内容。
   - 删除“首次启用 `--compaction` 要本机构建 15–46 分钟”的提示，改为：compactor 镜像从 `ghcr.io/zkidp/rdl-compactor` 拉取；设置 `RDL_COMPACTOR_BUILD=local` 时仍可本机构建。
6. **已知限制：**
   - 仅限开发环境（鉴权关闭）；
   - Arroyo 推迟到 v1.1；
   - RustFS 范围读性能问题已在上游修复、待发版；
   - J 栈默认配置在 SF10 上内存不足（OOM）；
   - 其他在 `docs/reports/` 中记录、仍然有效的限制。

   每条附来源链接。
7. **基准复现：** 简要说明如何运行 `rdl bench`，链接 `results/README.md` 和相关报告。
8. **上游贡献：** 列出本项目提交的上游 issue 和 PR 及其状态，来源是 `docs/PLAN.md` 和 `docs/upstream/`。只列已公开提交的，草稿不列。
9. **文档与许可。**

**写作要求：**

- 术语统一，例如 Iceberg REST catalog、object store、range GET。
- 命令同时给出 bash 和 PowerShell 两种写法（现有 README 的做法）。
- 不写营销性措辞，每个数字都要能在仓库内找到出处。

## 第 2 步：中文 README

新增 `README_ZH.md`：内容与英文版逐节对应，在现有中文 README 的基础上更新。两个文件的章节顺序、命令和数字必须一致。

## 第 3 步：版本号与更新日志

- 根目录 `Cargo.toml` 的 `version` 从 `0.1.0` 改为 `1.0.0`。各 crate 通过 `version.workspace = true` 继承；`Cargo.lock` 随之更新。`compactor/` 是独立工作区，不改。
- 新增 `CHANGELOG.md`，采用 Keep a Changelog 格式，写 `1.0.0` 一节：
  - 按“新增功能”“基准”“已知限制”分组；
  - 内容来自 `docs/PLAN.md` 的任务状态和各报告；
  - 每条一句话，附任务编号或 PR 链接。

## 验收

| 验收项 | 命令或方法 | 通过条件 |
| --- | --- | --- |
| 数字有出处 | 在报告中列出 README 里每个数字及其在 `results/README.md` 或报告中的出处 | 全部能对应，无自行计算的数字 |
| 中英一致 | 逐节对照 | 章节、命令、数字一致 |
| 链接有效 | 检查 README 中的仓库内相对链接 | 全部指向存在的文件 |
| 版本号 | `cargo metadata --format-version 1 --no-deps` | 各 crate 版本为 `1.0.0` |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 改动范围 | `git diff --stat main` | 只改动本卡“范围”中列出的文件 |

## 停止规则

- `results/README.md` 中找不到某个计划展示的数字：不要自行计算，在报告中列出缺失项，README 中省略。
- 发现现有结果或报告之间的数字互相矛盾：停止并汇报，不要自行选择其中一个。
- 不许改动 `results/`、`versions.lock`、`deploy/` 和任何代码逻辑。
- 不要创建标签或 Release。

## 交付

- PR：分支 `task/T26-v1-docs`。
- 报告：`docs/reports/T26.md`，按 `docs/tasks/_REPORT_TEMPLATE.md` 编写，包含数字出处表。
