# 上游 issue 跟踪

本项目在开发中发现的上游问题。规则见 `AGENTS.md` 的“上游问题：一律起草 issue”一节：代理起草，开发者审阅后用自己的账号提交。

**状态：** 待起草 → 待查重 → 草稿就绪 → 已提交 → 已修复 / 已关闭

| # | 上游仓库 | 问题 | 来源任务 | 影响 | 状态 | 草稿 | 上游链接 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `apache/iceberg-rust` | 开启 `with_row_selection_enabled(true)` 时，`Date32` 加 `Decimal128` 谓词返回 0 行；`expr_to_predicate` 丢弃 `Decimal128` 过滤条件 | T18 | **结果错误**（最优先） | 草稿就绪，待查重 | [T18-upstream-issues.md](../reports/T18-upstream-issues.md) Issue 3 |  |
| 2 | `apache/iceberg-rust` | `IcebergTableScan` 固定只输出 1 个分区，且忽略 `TaskContext` 的 `batch_size` | T18 | 性能 | 草稿就绪，待查重 | [T18-upstream-issues.md](../reports/T18-upstream-issues.md) Issue 1 |  |
| 3 | `apache/iceberg-rust` | `ArrowReader` 无条件开启 Parquet `RowFilter`，每个行组的 S3 范围读翻倍；没有 Parquet footer 缓存 | T18 | 性能 | 草稿就绪，待查重 | [T18-upstream-issues.md](../reports/T18-upstream-issues.md) Issue 2 |  |
| 4 | `rustfs/rustfs` | 页缓存命中的 1–4 MiB 范围读，内核态 CPU 是 MinIO 的 2.4–3.25 倍，首字节延迟约 2.3 倍 | T20 | 性能（R 栈比 M 栈慢约 19%） | 草稿就绪（已查重：截至 2026-12-07 无相同 issue，1.0.7 为最新版） | [T20.md](../reports/T20.md) 第 5 节 |  |
| 5 | `ArroyoSystems/arroyo` | Iceberg sink 的 `CONFIG_MAPPINGS` 缺少 `s3.session-token`，无法使用 REST catalog 下发的 STS 临时凭据；`our_config.remove("s3.path-style-access")` 应为 `config.remove(...)` | T10 | **功能不可用**（Arroyo 推迟到 v1.1 的原因） | 待起草（T10 报告有原因分析，无 issue 正文） | [T10.md](../reports/T10.md) “根因分析与复现” |  |
| 6 | `apache/iceberg-rust` | `RestCatalog::update_table` 返回的 `Table` 没有沿用 catalog 下发的 `s3.endpoint`，提交后立即扫描会访问默认 AWS S3 | T11 | 易用性 | 待评估（需确认是否符合 REST 规范的预期行为） | [T11.md](../reports/T11.md) “关键工程发现” |  |
| 7 | `apache/iceberg-rust` | `IcebergCatalogProvider` 只在会话建立时枚举表，之后外部新建的表在同一会话中查不到 | T06 | 易用性 | 待评估（可能属于功能请求） | [T06.md](../reports/T06.md) |  |

已有草稿暂时留在原报告里，不搬动。今后新起草的草稿放在本目录，文件名为 `<上游仓库名>-<短名>.md`。
