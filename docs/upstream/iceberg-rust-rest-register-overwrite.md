# 上游问题 #8：`RestCatalog::register_table` 无法传 `overwrite`

> **开发者说明**
> - **上游仓库：** `apache/iceberg-rust`
> - **来源：** v1.1 迁移工具设计（`docs/MIGRATION.md` D4、`docs/research.md` M3）。
> - **影响：** 功能缺失，有绕过办法：直接调用 REST 接口。
> - **查重（2026-12-08）：** 在 `apache/iceberg-rust` 中用 `gh search issues` / `gh search prs` 搜 “register_table overwrite”“register table overwrite”，无结果；相关的历史 issue 只有已关闭的 [#1516](https://github.com/apache/iceberg-rust/issues/1516)（实现 REST register_table）和 EPIC [#1508](https://github.com/apache/iceberg-rust/issues/1508)，都没有涉及 overwrite。`v0.11.0`（最新发布）与 `main` 都写死了 `Some(false)`。
> - **状态：** 草稿就绪。T27 实现时如果发现更多细节（例如 Lakekeeper 对 overwrite 的实际响应），在这里补充，再交开发者提交。

---

## Title

`RestCatalog::register_table` always sends `overwrite: false`; no way to re-register a newer metadata file

## Summary

The REST spec's `RegisterTableRequest` has an `overwrite` flag, and `iceberg-catalog-rest` already models it (`types.rs`, `RegisterTableRequest::overwrite: Option<bool>`). However, `RestCatalog::register_table` hard-codes `overwrite: Some(false)`, and the `Catalog` trait method takes no option for it. Callers that need to move an already-registered table forward to a newer metadata file (for example, the final incremental sync of a catalog migration) have to bypass the crate and build the HTTP request themselves.

## Environment

- `iceberg` / `iceberg-catalog-rest` 0.11.0 (latest release) and `main` as of 2026-12-08
- REST catalog: Lakekeeper v0.15.1 (supports `overwrite` on register)

## Where

- `crates/catalog/rest/src/catalog.rs` (v0.11.0, L1341–L1362): `overwrite: Some(false)`.
- `crates/iceberg/src/catalog/mod.rs` (v0.11.0, L121): `async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table>;`

## Expected

There is a way to register with `overwrite: true` through the crate's public API.

## Actual

`overwrite` is always `false`. Registering a table that already exists returns `TableAlreadyExists` (HTTP 409).

## Suggested fix

Change the `Catalog` trait as little as possible. Two options:

1. Add an inherent method on `RestCatalog` and `RestSessionCatalog`, for example `register_table_with_options(&self, ident, metadata_location, RegisterTableOptions { overwrite: bool })`, and have `register_table` call it with the default.
2. Alternatively, add a `register_table_overwrite` default method to the `Catalog` trait that returns `FeatureUnsupported` unless overridden, and override it only in the REST catalog.

The 409 mapping stays the same when `overwrite` is false.
