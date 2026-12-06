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
