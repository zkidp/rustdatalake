# T45 上游贡献：修正 Iceberg Flink 文档中不存在的 Hive 连接器下载链接

- **上游：** `apache/iceberg`（文档 `docs/docs/flink.md`）。原计划提 issue，草稿见 `docs/upstream/iceberg-flink2-hive-connector-doc-404.md`（跟踪表第 14 行）；改为直接提文档 PR。
- **前置：** 无
- **机器：** 本机即可（只改文档）。需要实际验证 JAR 组合时，用开发机 `rdl-dev2`；`rdl-dev3` 在 T37 期间独占，不要使用。
- **本仓库可改动：** `docs/upstream/iceberg-flink2-hive-connector-doc-404.md`（追加“PR 准备”一节）、`docs/upstream/iceberg-flink-doc-pr.md`（新增，PR 描述草稿）、`docs/upstream/README.md`（第 14 行状态）、`docs/reports/T45.md`。

## 背景

Iceberg 的 Flink Getting Started 文档会把 `{{ flinkVersion }}` 代入旧的 Maven 坐标 `flink-sql-connector-hive-2.3.9_2.12`。这个构件只发布到 Flink 1.19.3，所以 Flink 2.x 用户照着文档下载会得到 404。T36（Flink 2.3.1 + Iceberg 1.12.0 + HMS 3.1.3）实际验证了一组可用的 Hive Metastore 客户端 JAR，见 `bench/fraud/flink/hive-client-pom.xml` 和 `docs/reports/T36.md`。

## 步骤

1. **先读上游的规则：** `apache/iceberg` 的 `CONTRIBUTING.md`、根目录 `AGENTS.md`（含 AI 辅助贡献要求），以及文档站的构建说明（`site/` 或 `docs/` 下的 README）。照做，并在报告中写明。
2. **核对现状：**
   - 在最新 `main` 上确认 `docs/docs/flink.md` 仍有这个问题，查是否已有相关 issue 或 PR；
   - 用 `curl` 重新确认 404 和 Maven 上的版本列表；
   - 确认文档里 `flinkVersion` 变量当前的取值和定义位置。

   已修复或已有人在做时，停下汇报。
3. **改文档：**
   - 把 `flink-sql-connector-hive` 的下载说明限定在 Flink 1.x（构件确实存在的版本）。
   - 为 Flink 2.x 写清楚现状：Flink 没有发布 2.x 的 Hive 连接器。要用 `HiveCatalog` 需要自行提供 Hadoop 客户端和 Hive Metastore 客户端 JAR，并提醒不要把 `hive-metastore` 的传递依赖（例如 `commons-cli:1.2`）整体放进 Flink 的 `lib/`，否则启动时报 `NoSuchMethodError`。
     - 如果要给出具体 JAR 清单，只写 T36 实际验证过的组合，并注明验证时用的版本；
     - 如果上游维护者更倾向于只给原则性说明，就写原则，不列清单。按文档现有风格取舍，在 PR 描述里说明理由。
   - 可以顺带提一句：不需要 HMS 时可以用 REST catalog。
   - 只改与此问题相关的段落，不做其他文档调整。
4. **验证：**
   - 按上游说明在本地构建文档站，确认页面渲染正常、链接有效（Flink 1.x 的链接能下载，Flink 2.x 不再出现 404 链接）；
   - 构建工具要求的 Python 环境放在临时虚拟环境或容器里，不装到系统里，也不提交任何 Python 文件；
   - 构建方式太重时，至少用上游的 Markdown 和链接检查工具检查一遍，写明做了哪些。
5. **PR 描述草稿：** 写到 `docs/upstream/iceberg-flink-doc-pr.md`，英文，按 Apache Iceberg 的惯例写标题（例如 `Docs: ...`），说明问题、复现（`curl` 404）、改动和验证。
6. **停在这里：** 不要 fork、不要推送、不要开 PR、不要在 GitHub 上留言。报告中写明本地分支和提交号，由开发者审阅后决定。

## 验收

| 项 | 标准 |
| --- | --- |
| 上游规则 | 报告列出要求及满足方式 |
| 文档 | Flink 2.x 不再出现 404 链接，并有准确的替代说明；Flink 1.x 原说明保留 |
| 验证 | 文档站本地构建或链接检查通过，写明方法 |
| 交付物 | 本地分支（未推送）、PR 描述草稿、`docs/reports/T45.md` |

## 停止规则

- 上游已修复或已有 PR：停下汇报。
- 修正需要改动文档站的构建配置或模板变量定义：停下汇报，附方案。

## 交付

- 本仓库一个 PR，分支 `task/T45-upstream-iceberg-flink-doc`，只含文档。
- 上游改动只留在本地分支上。
