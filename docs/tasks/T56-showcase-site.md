# T56 示例展示页面（GitHub Pages）

- **状态：** 已写卡（2026-12-13），开发者确认下面 3 个问题后派发。
- **里程碑：** M13（展示与推广）。
- **前置任务：** 无。数据来自已合并的 T15–T17（云上 TPC-H）和 T37（实时反欺诈与反洗钱）。
- **机器：** 开发者本机（Windows）即可，不需要 Docker。
- **派发前需开发者确认：**
  1. **前端用浏览器 JavaScript：** 页面里的交互用原生 JavaScript，不用 npm，不引入任何第三方前端库。AGENTS.md 禁止新增 Python、Node、Go 脚本；在浏览器里运行的页面代码不属于这一类，但它是项目里的新语言，所以要开发者同意。
  2. **开启 GitHub Pages：** 仓库设置 → Pages → Source 选 “GitHub Actions”。这一步只能开发者自己操作，公开仓库免费。
  3. **地址：** 用默认的 `https://zkidp.github.io/rustdatalake/`，不配置自定义域名。
- **可以改动：**
  - `site/`（新增）：`index.html`、`app.js`、`style.css`、`architecture.svg`、生成的 `data.js`；
  - `crates/rdl-bench/src/site.rs`（新增）、`crates/rdl-bench/src/lib.rs`（导出新模块）、`crates/rdl-cli/src/bench.rs`（新增子命令）；
  - `.github/workflows/pages.yml`（新增），`.github/workflows/ci.yml` 中 `check` job 加一步数据一致性检查；
  - `README.md`、`README_ZH.md`：顶部加展示页面链接；
  - `docs/reports/T56.md`。
- **不能改动：** `results/` 下已有的结果文件，以及现有基准的计算逻辑（`report.rs`、`fraud_report.rs` 只能被调用，不能改）。

## 目标

做一个公开的静态展示页面，让没有时间读完 README 的人（招聘方、潜在用户、上游维护者）用 2 分钟看懂三件事：

1. **它是什么：** 一个命令拉起的零 JVM 湖仓；
2. **它擅长什么、不擅长什么：** 批量强，毫秒级流式判定不如 Flink。如实写，不夸大；
3. **证据：** 可交互的基准图表，数据来自仓库里的结果文件，基准更新后页面跟着更新。

## 页面结构（单页）

| # | 区块 | 内容 | 数据 |
|---|---|---|---|
| 1 | 首屏 | 一句话介绍；3 个关键数字：SF1 比 Spark 快 4.78 倍、SF10 整栈 CPU 是 Spark 的 1/4.24、R 栈 SF1 空闲内存 487 MiB；按钮：GitHub、快速开始 | `summary.csv` |
| 2 | 架构 | 手绘的 `architecture.svg`，内容与 README 的 Mermaid 图一致，但不依赖 Mermaid 运行时；下方是“适用场景”表，与 README 相同 | 静态 |
| 3 | 批量基准 | ① 逐条查询耗时：22 条 TPC-H 查询的热轮中位数，可切换 SF1/SF10，可勾选显示哪些栈；鼠标悬停显示数值；② 4 张小卡片：冷启动、峰值内存、整栈 CPU、镜像大小；③ 如实列出 README 中的说明，例如 R 栈比 M 栈慢 1.22–1.38 倍及原因 | `queries.csv`、`summary.csv`（主运行 `gcp-manual-20261206`） |
| 4 | 实时基准 | ① W1、W2 切换的最高可持续速率柱状图（9 个组）；② 档位明细：选一个组，表格列出各档的实际速率、判定延迟 p99、新鲜度 p99 或告警 p99、整栈 CPU、内存、是否可持续；③ 结论原样采用 README 的 4 条 | `results/fraud/*.csv` |
| 5 | 快速开始 | 终端样式的命令记录：`rdl up --seed tpch-sf1` → `rdl sql` 执行 README 里的 3 条示例查询。输出必须来自一次真实运行（见“终端记录”） | 静态 |
| 6 | 上游贡献 | 与 README 的上游贡献表相同，链接到各 issue 和 PR | 静态 |
| 7 | 页脚 | 方法说明链接（`results/README.md`、`results/fraud/README.md`）、数据对应的 git 提交、许可证 | `data.js` |

**设计要求：**
- 浅色和深色都可用（跟随 `prefers-color-scheme`），手机上能正常阅读；
- 图表颜色对色盲友好：每个栈固定一种颜色，全页一致，R 栈用强调色；
- 每张图都有标题、单位和数据来源说明；
- 不使用 Web 字体和外部 CDN，页面所有文件都在 `site/` 里；
- 页面总大小（不含 `data.js`）不超过 200 KB。

## 数据：用 Rust 生成 `data.js`

页面上的数字必须和 `results/README.md`、`results/fraud/README.md` 完全一致，所以由 Rust 计算，不在浏览器里重算。

- **新子命令：** `rdl bench site --output site/`
  - 读 `results/cloud/gcp-manual-20261206/` 和 `results/fraud/` 下的 CSV；
  - 复用 `rdl-bench` 现有报告代码里的统计函数（热轮中位数、最高可持续速率等），不另写一套；
  - 输出 `site/data.js`，内容为 `window.RDL_SITE_DATA = {...};`。用脚本标签加载，所以直接双击打开 `index.html`（`file://`）也能显示，不需要本地服务器。
- **只读白名单里的文件：**
  - `queries.csv`、`summary.csv`；
  - `results/fraud/` 下的 `fraud_*.csv`。

  不读 manifest、日志和 `resources.csv` 原始采样，避免把机器信息带上公开页面。
- **数据随仓库提交：** `data.js` 生成后提交进仓库。`ci.yml` 的 `check` job 加一步：执行 `rdl bench site --output site/` 后 `git diff --exit-code site/data.js`，不一致就失败，防止结果更新了页面却没更新。
- **单元测试：** 对生成的数据断言几个关键值等于 README 表格里的数字，至少包括：
  - SF1 R 栈热轮中位数 6.06 秒；
  - SF10 R 栈整栈 CPU 1,466.82 秒；
  - r-redis W1 最高可持续 500；
  - f-tuned W2 最高可持续 5000。

## 终端记录

- 在 `rdl-dev2` 上，按 AGENTS.md 的锁规则（T46、T52 也在用这台机器，先确认锁空闲），运行一次 `rdl up --seed tpch-sf1`，然后用 `rdl sql` 执行 README 的 3 条示例查询。原样保存输出，存为 `site/` 里的静态 HTML 片段。
- **去掉隐私信息：** 用户名、主机名、路径、凭据都要删掉。凭据在 `deploy/.env` 里，不会出现在输出中，但仍要逐行检查。
- 耗时数字原样保留，并注明“开发机上的一次运行，仅作演示”。

## 部署

- **`pages.yml`：**
  - 推送到 `main` 且改动了 `site/**` 时触发，用 `actions/upload-pages-artifact` 和 `actions/deploy-pages` 发布 `site/` 目录；
  - PR 上只上传产物、不发布，供预览；
  - Actions 固定到提交 SHA；权限只给 `pages: write` 和 `id-token: write`。
- **不在 Pages 工作流里编译 Rust**，`data.js` 已提交在仓库中。

## 验收

| 项 | 标准 |
|---|---|
| 数据一致 | 单元测试通过；页面首屏和两个基准区块的数字与两份结果 README 一致（报告里逐项列出对照） |
| 离线打开 | 直接双击 `site/index.html`，所有区块正常显示，浏览器控制台没有报错 |
| 交互 | SF1/SF10 切换、栈勾选、W1/W2 切换、组选择都正常；鼠标悬停显示数值 |
| 外观 | 浅色、深色、手机宽度（375 px）三种情况的截图放进报告 |
| 隐私 | `site/` 里搜索不到机器别名、用户名、内网地址和凭据（报告附搜索命令和结果） |
| CI | `check` job 的一致性检查通过；`pages.yml` 在 PR 上能成功上传产物 |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` 通过 |

## 停止规则

- 页面上任何数字与结果 README 不一致，又找不到原因：停下汇报，不能手改 `data.js`。
- 需要引入第三方前端库、构建工具或外部 CDN：停下汇报。
- 需要修改 `results/` 下的结果文件或现有报告的计算逻辑：停下汇报。

## 交付

- 一个 PR，分支 `task/T56-showcase-site`。
- 报告 `docs/reports/T56.md`（含截图和数字对照表）。
- 开发者开启 Pages 后，合并即发布。
