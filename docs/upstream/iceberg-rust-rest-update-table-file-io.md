# 上游问题 #6：`RestCatalog::update_table` 返回的 `Table` 丢失表级配置（`s3.endpoint` / vended credentials）

> **开发者说明**
> - **上游仓库：** `apache/iceberg-rust`
> - **提交入口：** 在已有的开放 PR 下评论：[https://github.com/apache/iceberg-rust/pull/3784](https://github.com/apache/iceberg-rust/pull/3784)
> - **评估与查重结论：** **草稿就绪（评论）**。
>   - **评估依据（确认为上游缺陷，而非预期行为）：** 按 Apache Iceberg REST Catalog OpenAPI 规范，`POST /v1/{prefix}/namespaces/{namespace}/tables/{table}` 的响应 `CommitTableResponse` **只包含 `metadata-location` 与 `metadata`**，故意不包含 `config`（如 `s3.endpoint`）或 `storage-credentials`。Iceberg Java（`RESTTableOperations.commit`）在提交后仅更新表元数据并保留原 `Table` 的 `FileIO`；而 `apache/iceberg-rust` 在 `v0.11.0`（[`crates/catalog/rest/src/catalog.rs#L1408-L1486`](https://github.com/apache/iceberg-rust/blob/20eb0feddac8f40bb9e9108a0744b7f356d69480/crates/catalog/rest/src/catalog.rs#L1408-L1486)）与 `main`（[`ea17ba2d` 第 1253–1330 行](https://github.com/apache/iceberg-rust/blob/ea17ba2d5e45b744b7ab9726bd5f6655ad285161/crates/catalog/rest/src/catalog.rs#L1253-L1330)）中仅用 catalog 级属性重建 `FileIO`，导致提交后返回的 `Table` 丢失了 `load_table` 时由 catalog 下发的 `s3.endpoint` 与 vended credentials。
>   - **查重结果：** 上游在 [PR #2651 review](https://github.com/apache/iceberg-rust/pull/2651#discussion_r4400728825) 中已确认这是缺陷，并已开启修复 PR **[apache/iceberg-rust#3784](https://github.com/apache/iceberg-rust/pull/3784)**（`refactor(catalog)!: return the committed metadata from update_table`，2026-11-30 提交，正在审阅中），改为返回 `UpdateTableResult` 并让 `Transaction` 复用原 `Table` 的 `FileIO`（与 Iceberg Java 对齐）。
> - **建议提交的形式：** 不再新开重复 issue；在 PR [#3784](https://github.com/apache/iceberg-rust/pull/3784) 下发表一条简短评论，补充我们在 Lakekeeper + RustFS（自定义 `s3.endpoint` + STS vended credentials）上的真实踩坑复现作为支持证据。
> - **开发者注意事项：** 提交前先看 PR #3784 是否已经合并；若已合并则无需评论，可将跟踪表状态更新为“上游已修复（未发布）”。

---

## Comment Draft for `apache/iceberg-rust#3784`

Posting target: `https://github.com/apache/iceberg-rust/pull/3784`

```markdown
+1 for this change — we hit this exact bug in practice when running compaction against **Lakekeeper `v0.15.1`** (`sts-enabled: true`, `path-style-access: true`) backed by a custom S3-compatible endpoint (**RustFS `1.0.7`**).

Because `CommitTableResponse` per the REST spec intentionally omits both `config` (`s3.endpoint`, `s3.path-style-access`) and `storage-credentials`, calling `Transaction::commit()` returned a `Table` whose rebuilt `FileIO` only saw client-level catalog properties. When the client relied purely on Lakekeeper-vended table config (without duplicating `s3.endpoint` in local catalog props), immediately scanning the returned `Table` after commit sent requests to default AWS S3 and failed with `403 InvalidAccessKeyId`.

Having `Catalog::update_table` return `UpdateTableResult` and letting `Transaction` retain the original `Table`'s `FileIO` (matching Iceberg Java's `RESTTableOperations`) cleanly eliminates this pitfall and avoids requiring clients to work around it by duplicating `s3.endpoint` locally or re-calling `load_table`.
```
