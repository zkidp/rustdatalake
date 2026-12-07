# T17 报告生成与发布

- **里程碑：** M6
- **前置任务：** 第 1 阶段只需 T15（G3 已通过）；第 2 阶段需要 T16 已经由开发者执行并取回云上结果
- **范围：** `crates/rdl-bench` 中的报告模块、`rdl bench report` 子命令、`results/README.md`。

## 目标

从云上的原始 CSV 生成图表和一份结果说明，任何人都可以按说明复现。

## 分两个阶段

T16 的云上运行要等开发者执行，所以本卡分两个阶段：

- **第 1 阶段（现在做）：** 实现 `rdl bench report` 和 `--compare`，用本机结果做样例和测试，开 PR。不写正式的 `results/README.md`，不提交任何结果数据。
- **第 2 阶段（云上结果取回后，另行派发）：** 用云上的正式结果和复跑结果生成 `results/README.md`，提交原始数据，交给开发者审阅。

### 第 1 阶段的样例数据

- 本机有两份完整结果：`rdl-dev:~/work/rustdatalake/results/local/20261206T141658Z/`（T15 第 1 次）和 `rdl-dev:~/work/rustdatalake/results/local/20261206T175159Z/`（T15 第 2 次）。只读取，不要修改或删除。
- 从中裁剪出一份小样例放进 `crates/rdl-bench/tests/fixtures/`，用于快照测试：保留全部栈和配置，`resources.csv` 可以抽样以减小体积，单个样例目录不超过 1 MB。
- 本机结果只有 SF1，云上结果有 SF1 和 SF10。代码要能处理多个规模，测试中可以构造一份包含两个规模的样例。
- 可以用两份本机结果在本地试生成图表，检查效果。生成的图片和 README 草稿不提交，必要时截取说明写进报告。

## 要求

1. 新增子命令 `rdl bench report <results-dir>`，用 `plotters` 生成 SVG 图表（不使用 Python）：
   - 每套栈的空闲内存和峰值内存，分组柱状图，按规模分组；
   - 冷启动时间，柱状图，并画出最小值到最大值的误差线；
   - 22 条查询的热查询中位数延迟，逐条的分组柱状图，纵轴用对数刻度，标出 MISMATCH 和 FAIL；
   - 镜像体积和 CPU 秒，表格即可，不画图。
   - J 栈的 default 和 tuned 两组结果都要画进图里。
2. `results/README.md` 包括：
   - 测试机器规格（取自 manifest）；
   - 方法摘要，链接到 DESIGN.md；
   - 图表；
   - 一张汇总表；
   - 复现命令；
   - 已知局限，例如只测了单机、只测了 TPC-H、只覆盖了 SF1 和 SF10。
   - 结论只陈述数字，不使用"降维打击"之类的措辞。
3. 新增 `rdl bench report <results-dir> --compare <rerun-dir>`：逐栈、逐配置、逐规模比较两次运行的热轮中位数和单条查询中位数，输出偏差表，标出偏差超过 15% 的项目。第 1 阶段用 T15 的两份本机结果测试。
4. 只发布云上的结果（第 2 阶段）。`.gitignore` 忽略了 `results/` 下除 `README.md` 以外的所有内容（避免运行中的结果目录让 manifest 的 `git_dirty` 变成 `true`），提交云上数据时用 `git add -f`。原始 CSV 和 manifest 一并提交（体积超过 50 MB 时改为放进 GitHub Release 附件）。

## 验收

第 1 阶段：


- `rdl bench report` 对一份样例结果目录能生成全部图表，并有快照测试，比对 SVG 的结构，不比对像素。
- `--compare` 对两份样例能输出偏差表，并有单元测试。
- 遵守 `AGENTS.md`：fmt、clippy、`cargo test --workspace` 通过；新增依赖（例如 `plotters`）写进报告并说明理由。

第 2 阶段：

- 复现性：主报告和复跑的中位数偏差不超过 15%。超出的指标要在 README 中标注出来，不能删掉。
- 由开发者审阅 README 后再决定是否公开，代理不得自行发布或推送到公开渠道。

## 第 2 阶段派发说明（2026-12-07 补充）

### 数据位置

云上两轮结果都在开发者本机主检出目录（未入库，`results/` 被忽略）：

| 角色 | 目录 | 机器 | 备注 |
| --- | --- | --- | --- |
| 主运行 | `C:\Users\zip\Desktop\rustdatalake\results\cloud\gcp-manual-20261206\` | 手动开的 `c3-standard-8`，`us-west1-b`，Ubuntu 26.04，Docker 29.10.1 | 没有 `run-info.json`，机器信息取自 `manifest.json`；2026-12-06 20:38–22:50 UTC |
| 复跑 | `C:\Users\zip\Desktop\rustdatalake\results\cloud\20261207t000351z-repeat\` | `c3-standard-8`，`us-central1-b`，Ubuntu 26.04，Docker 29.10.1 | 有 `run-info.json`、`vm-meta.env`、`bench.log`；2026-12-07 00:03–02:16 UTC |

两轮都是 commit `87c04d5`、`--profile cloud`。把两个目录复制到自己的工作树的 `results/cloud/` 下，目录名保持不变。只读取原目录，不要修改或删除。

### 步骤

1. **先补算镜像体积。** 用 T22 的 `rdl bench backfill-image-sizes` 分别处理两个副本目录。补算后 `summary.csv` 为新口径，`summary.orig.csv` 为原始读数，两个文件都提交。预期结果：R 417,482,438 B、M 342,252,987 B、J 1,683,513,198 B（两轮相同）。
2. 用主运行生成 `results/README.md` 和图表：`rdl bench report results/cloud/gcp-manual-20261206 --compare results/cloud/20261207t000351z-repeat`。
3. 用 `git add -f` 提交两个结果目录（含 `raw/` 中 J 栈失败查询的原始输出）、图表和 `results/README.md`。

### README 必须写明的事实

- **复现性：** 7 组热轮中位数偏差都在 15% 以内（最大为 M 栈 SF1 的 +8.2%）。单条查询中位数有 8 项超过 15%（5 项 j/default，3 项 M 栈 SF1 的百毫秒级短查询），逐项列出，不能删。
- **两轮机器不完全相同：** 地区不同（`us-west1-b` 对 `us-central1-b`），主运行是手动开的机器而不是 T16 脚本创建的。
- **j/default SF10 内存溢出：** 主运行 14 次 FAIL、复跑 20 次 FAIL，全部是 Spark 默认 1 GB 驱动内存不够（Java heap space / UNABLE_TO_ACQUIRE_MEMORY），失败的查询每次不同。按设计如实报告，不重试、不改配置；j/tuned 两轮都是 132/132 MATCH。
- **R 栈比 M 栈慢：** SF1 1.22–1.32 倍、SF10 1.37–1.38 倍。原因见 `docs/reports/T20.md`，并链接已提交的上游 issue [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059)。
- **镜像体积口径**（见 `docs/reports/T22.md`）：
  - 镜像为压缩下载体积（`linux/amd64`，栈内共享层去重）；
  - R、M 的总量另加 `rdl` release 二进制，这部分是**未压缩**大小，对 R、M 偏保守；
  - J 栈的两个本地构建镜像按“固定基础镜像 + 3 个固定 JAR”计算，不含 Dockerfile 中其他步骤产生的层。
- 主运行的结论数字（以 README 生成结果为准，先核对）：R 比 j/tuned 快 4.8 倍（SF1）和 2.8 倍（SF10）；SF10 的整栈 CPU 秒 R 1467、j/tuned 6224；SF10 峰值内存三者接近（约 13.7–14.1 GiB）。

### 停止规则（补充）

- `--compare` 的结果与上面列出的复现性数字不一致：停止并汇报，不要调整阈值或剔除数据。
- 单个结果目录超过 50 MB：停止并询问是否改用 GitHub Release 附件。
