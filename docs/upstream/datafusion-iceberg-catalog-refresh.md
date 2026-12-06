# 上游问题 #7：`IcebergCatalogProvider` 仅在会话建立时枚举表，外部新建表不可见

> **开发者说明**
> - **上游仓库：** `apache/datafusion-iceberg`（原 `apache/iceberg-rust` 的 DataFusion 集成已于 2026-09-17 迁移至此仓库）
> - **提交入口：** 在开放议题或修复 PR 下评论：
>   - 议题：[https://github.com/apache/datafusion-iceberg/issues/24](https://github.com/apache/datafusion-iceberg/issues/24)（与 [#165](https://github.com/apache/datafusion-iceberg/issues/165)）
>   - 活跃修复 PR：[https://github.com/apache/datafusion-iceberg/pull/166](https://github.com/apache/datafusion-iceberg/pull/166)
> - **评估与查重结论：** **草稿就绪（评论）**。
>   - **评估依据（确认为上游已认可的局限/待补功能，而非永久有意设计）：**
>     - 在原仓库开放议题 [apache/iceberg-rust#1163](https://github.com/apache/iceberg-rust/issues/1163)（`Refresh schema information in iceberg datafusion catalog provider`）中，维护者 `@liurenjie1024` 明确回复：*"We should not remove this, this is a feature to implement."*
>     - 迁移至 `apache/datafusion-iceberg` 后，该问题被列为 [apache/datafusion-iceberg#24](https://github.com/apache/datafusion-iceberg/issues/24)（`CatalogProvider Limitations: Query Scoped Resolution`）第 1 条核心问题，且上游已于 2026-12-04 提交开放 PR **[apache/datafusion-iceberg#166](https://github.com/apache/datafusion-iceberg/pull/166)**（`fix: see tables other clients create or drop after the catalog is built`），改为在异步 `SchemaProvider::table()` 中动态向 catalog 查询表是否存在；外部新建 namespace 的同类问题则另由开放议题 [apache/datafusion-iceberg#165](https://github.com/apache/datafusion-iceberg/issues/165) 跟踪（因 DataFusion 的 `CatalogProvider::schema()` 是同步方法）。
>   - 固定源码位置（`v0.11.0` `20eb0fed`）：[`crates/integrations/datafusion/src/catalog.rs#L48-L58`](https://github.com/apache/iceberg-rust/blob/20eb0feddac8f40bb9e9108a0744b7f356d69480/crates/integrations/datafusion/src/catalog.rs#L48-L58)（构造时一次性 `list_namespaces`）与 [`crates/integrations/datafusion/src/schema.rs#L69-L123`](https://github.com/apache/iceberg-rust/blob/20eb0feddac8f40bb9e9108a0744b7f356d69480/crates/integrations/datafusion/src/schema.rs#L69-L123)（构造时一次性 `list_tables`）。
> - **建议提交的形式：** 不再新开重复 issue；在 PR [#166](https://github.com/apache/datafusion-iceberg/pull/166)（或 [#24](https://github.com/apache/datafusion-iceberg/issues/24)）下留一条简短支持评论，说明交互式 SQL 终端 + 外部流写入引擎（RisingWave）并发建表场景。
> - **开发者注意事项：** 提交前先确认 PR #166 是否仍在开放状态；若已合并则无需评论，可将跟踪表状态改为“上游已修复（未发布）”。

---

## Comment Draft for `apache/datafusion-iceberg#166` (or `#24`)

Posting target: `https://github.com/apache/datafusion-iceberg/pull/166` (related issue: `https://github.com/apache/datafusion-iceberg/issues/24`)

```markdown
Strong +1 for this PR! We ran into this exact limitation with `iceberg-datafusion 0.11.0` in an interactive DataFusion SQL REPL connected to a Lakekeeper REST catalog alongside external writers (a batch loader and a RisingWave streaming sink creating new Iceberg tables in an existing `demo` namespace).

Because `IcebergCatalogProvider::try_new` / `IcebergSchemaProvider` snapshotted `list_tables` once at session startup ([`schema.rs#L69-L123`](https://github.com/apache/iceberg-rust/blob/20eb0feddac8f40bb9e9108a0744b7f356d69480/crates/integrations/datafusion/src/schema.rs#L69-L123)), any table created by another writer after the REPL session started could not be queried until the user restarted the session. Resolving table existence dynamically against the catalog in async `SchemaProvider::table()` directly solves the most common long-lived CLI / notebook / streaming-companion workflow, and pairs nicely with #165 for newly created namespaces.
```
