# 上游问题 #5：Arroyo Iceberg Sink 对 REST Catalog STS 凭据与 `s3.path-style-access` 处理缺陷

> **开发者说明**
> - **上游仓库：** `ArroyoSystems/arroyo`
> - **提交入口：** 新建 issue：[https://github.com/ArroyoSystems/arroyo/issues/new](https://github.com/ArroyoSystems/arroyo/issues/new)（如需附带小补丁，可在审阅下方 diff 后另行 fork 提 PR）
> - **查重结论：** **草稿就绪（无重复 issue；部分子问题已在 `master` 未发布修复，其余 2 处问题在 `master` 仍存在）**。
>   - 已检查最新正式版 `v0.16.0`（`34e04bda`，2026-11-17）与默认分支 `master`（`3f8addb3`，2026-11-25）：
>     1. **`CONFIG_MAPPINGS` 缺少 `s3.session-token`：** 已在 `master` 上由 [PR #1163](https://github.com/ArroyoSystems/arroyo/pull/1163)（2026-09-22 合并，升级 DataFusion 54 与 iceberg 0.10.1）修复为 `("s3.session-token", "aws_session_token")`，但该改动**未包含在最新正式版 `v0.16.0` 中**（`v0.16.0` 从旧分支切出，仍停留在 `iceberg-catalog-rest 0.6.0`）。
>     2. **`our_config.remove("s3.path-style-access")` 应为 `config.remove("s3.path-style-access")`：** **在 `v0.16.0`（第 314 行）与 `master`（第 351 行）均仍存在**，`our_config` 仅包含 `CONFIG_MAPPINGS` 映射后的 `aws_*` 键，永远不会包含 `"s3.path-style-access"`，导致 catalog 下发的 `s3.path-style-access` 被静默丢弃。
>     3. **用户显式传入静态 `storage.aws_access_key_id` 时与 catalog 下发的 `s3.session-token` 混用冲突（且 `IcebergRestCatalog` 无法透传 `X-Iceberg-Access-Delegation` 请求头）：** **在 `v0.16.0` 与 `master` 均仍存在**，覆盖静态 AK/SK 时未清理来自 catalog 的 `aws_session_token` / `s3.session-token`，导致 RustFS/S3 返回 HTTP 400 `invalid token2`。
> - **建议提交的形式：** 新 issue（文末附有针对 `master` `3f8addb3` 的 diff 补丁草稿以及面向 `v0.16.x` 的回移参考 diff；代理未编译补丁也未 fork 仓库）。
> - **开发者注意事项：** 提交前请确认是否希望同步呼吁在 `v0.16.1` 回移 PR #1163 的 `s3.session-token` 映射（或者待 `v0.17.0` 发布后再在 rustdatalake v1.1 恢复 Arroyo 支持）。

---

## Title

`fix(iceberg): s3.path-style-access lookup reads wrong map (`our_config` instead of `config`), and static S3 credentials conflict with catalog-vended STS session tokens`

## Issue Body

### Summary

In Arroyo's Iceberg sink (`arroyo-connector-filesystem`), two bugs remain on `master` (and a third already-fixed bug still breaks the latest release `v0.16.0`) when writing to an Iceberg REST catalog that vends STS credentials and advertises `s3.path-style-access` (e.g., Lakekeeper + RustFS / MinIO):

1. **Bug still present on `master` (`3f8addb3`) and `v0.16.0` (`34e04bda`):** `IcebergTable::get_storage_provider()` calls `our_config.remove("s3.path-style-access")` instead of `config.remove("s3.path-style-access")`. Because `our_config` only holds keys mapped through `CONFIG_MAPPINGS` (`aws_*`), `our_config.remove("s3.path-style-access")` is always `None`, silently discarding the catalog's `s3.path-style-access` setting.
2. **Bug still present on `master` (`3f8addb3`) and `v0.16.0` (`34e04bda`):** When a user passes static `storage.aws_access_key_id` / `storage.aws_secret_access_key` against a REST catalog that vends STS credentials (`s3.session-token`), Arroyo overwrites the access key / secret key without clearing the catalog-vended session token (both in `get_storage_provider()` and in the merged `RestCatalog` properties), and `IcebergRestCatalog` provides no way to send `X-Iceberg-Access-Delegation: client-managed`. As a result, S3 rejects manifest/data writes with HTTP 400 (`InvalidRequest: invalid token2`).
3. **Bug present in latest release `v0.16.0` (`34e04bda`), fixed on `master` by #1163 (unreleased):** `v0.16.0` lacks `("s3.session-token", "aws_session_token")` in `CONFIG_MAPPINGS`, so omitting static credentials causes Parquet uploads to fail with HTTP 400 (`InvalidRequest: invalid token1`) — making `v0.16.0` unable to write to STS-enabled REST catalogs under *either* configuration.

### Environment

- **Tested empirically on:** Arroyo `v0.16.0` (`ghcr.io/arroyosystems/arroyo:0.16.0@sha256:e107387dd7520e199bde3c404c407a242512140b49104f02afb82ff0dcff353f`, commit [`34e04bda`](https://github.com/ArroyoSystems/arroyo/commit/34e04bda840d9bcd4e1e9dadb7a222a64a7d4b03)) with Lakekeeper `v0.15.1` (`sts-enabled: true`, `path-style-access: true`) and RustFS `1.0.7` on Linux x86_64 (4-core Intel N100, Ubuntu 22.04, Docker 29).
- **Verified on `master`:** Source inspection at `master` commit [`3f8addb3`](https://github.com/ArroyoSystems/arroyo/commit/3f8addb33dfda31fa3084055e2d490bc7fa32997) (2026-11-25) confirms `("s3.session-token", "aws_session_token")` was added in #1163, while bugs #1 (`our_config.remove("s3.path-style-access")`) and #2 (stale session-token when static creds are set; no custom REST headers) are still present.

### Minimal Reproduction

1. Start an S3-compatible store (RustFS `1.0.7` or MinIO) with bucket `lake`, and Lakekeeper `v0.15.1` configured with a warehouse `lake` using `sts-enabled: true` and `path-style-access: true`.
2. Start Arroyo `v0.16.0` and submit an Iceberg sink pipeline targeting Lakekeeper:
   - **Case A (with static S3 creds in `WITH`):**
     ```sql
     CREATE TABLE orders_src (counter BIGINT UNSIGNED NOT NULL)
     WITH (connector = 'impulse', event_rate = '10');

     CREATE TABLE orders_iceberg (counter BIGINT UNSIGNED NOT NULL)
     WITH (
       connector = 'iceberg',
       type = 'sink',
       'catalog.type' = 'rest',
       'catalog.rest.url' = 'http://lakekeeper:8181/catalog',
       'catalog.warehouse' = 'lake',
       namespace = 'demo',
       table_name = 'orders_arroyo',
       'rolling_policy.interval' = '60s',
       'storage.aws_endpoint' = 'http://rustfs:9000',
       'storage.aws_region' = 'us-east-1',
       'storage.aws_access_key_id' = '<root_key>',
       'storage.aws_secret_access_key' = '<root_secret>',
       'storage.virtual_hosted_style_request' = 'false',
       'storage.aws_allow_http' = 'true'
     );

     INSERT INTO orders_iceberg SELECT counter FROM orders_src;
     ```
   - **Case B (without static S3 creds, relying on vended STS credentials from Lakekeeper):** Same DDL without `storage.aws_access_key_id`, `storage.aws_secret_access_key`, and `storage.virtual_hosted_style_request`.

### Expected Behavior

- **Case B (vended credentials):** Arroyo maps `s3.session-token` → `aws_session_token` and `s3.path-style-access` from `config` → `virtual_hosted_style_request`, writing both Parquet data files and Iceberg metadata manifests cleanly using Lakekeeper's STS credentials without needing static keys or manual `virtual_hosted_style_request` overrides.
- **Case A (explicit static credentials):** Providing static `storage.aws_access_key_id` / `storage.aws_secret_access_key` (or configuring `X-Iceberg-Access-Delegation: client-managed`) does not send a mismatched catalog-vended `s3.session-token` / `aws_session_token` alongside static keys.

### Actual Behavior (Logs from `v0.16.0`)

- **Case A (static credentials supplied):** Parquet upload succeeds, then at the 60s Iceberg commit the manifest write fails because `iceberg-catalog-rest` merges user static keys over Lakekeeper's STS keys while keeping Lakekeeper's `s3.session-token`:
  ```text
  error in connector: Iceberg catalog error: Unexpected => Failure in doing io operation,
  source: Unexpected (persistent) at write,
  context: { uri: http://rustfs:9000/lake/<table-uuid>/metadata/<uuid>-m0.avro,
             response: Parts { status: 400, ... }, service: s3, ... }
  => S3Error { code: "InvalidRequest", message: "invalid token2" }
  ```
- **Case B (no static credentials):** On `v0.16.0`, Parquet upload fails immediately because `CONFIG_MAPPINGS` omits `s3.session-token` (fixed on `master` in #1163, not released in `v0.16.0`):
  ```text
  error in connector: Generic S3 error: Error performing
  POST http://rustfs:9000/lake/<table-uuid>/data/<uuid>.parquet?uploads=
  - Server returned non-2xx status code: 400 Bad Request:
  <Error><Code>InvalidRequest</Code><Message>invalid token1</Message></Error>
  ```
- **Path-style access (both `v0.16.0` and `master`):** `our_config.remove("s3.path-style-access")` always returns `None` because `"s3.path-style-access"` is never inserted into `our_config`; it remains unconsumed in `config`.

### Suspected Root Cause (Pinned Source Links)

1. **`our_config.remove("s3.path-style-access")` typo (dead code on `master` and `v0.16.0`):**
   - `master` (`3f8addb3`): [`crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs#L342-L358`](https://github.com/ArroyoSystems/arroyo/blob/3f8addb33dfda31fa3084055e2d490bc7fa32997/crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs#L342-L358)
   - `v0.16.0` (`34e04bda`): [`crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs#L305-L321`](https://github.com/ArroyoSystems/arroyo/blob/34e04bda840d9bcd4e1e9dadb7a222a64a7d4b03/crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs#L305-L321)
2. **Stale session token when user supplies static credentials:**
   - `master` (`3f8addb3`): [`crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs#L360-L362`](https://github.com/ArroyoSystems/arroyo/blob/3f8addb33dfda31fa3084055e2d490bc7fa32997/crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs#L360-L362) merges `storage_options` onto `our_config` without dropping `aws_session_token` when the user overrides `aws_access_key_id` without a token; [`#L223-L227`](https://github.com/ArroyoSystems/arroyo/blob/3f8addb33dfda31fa3084055e2d490bc7fa32997/crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs#L223-L227) passes user `s3.access-key-id`/`s3.secret-access-key` into `RestCatalogBuilder` `props`, and `IcebergRestCatalog` ([`config.rs`](https://github.com/ArroyoSystems/arroyo/blob/3f8addb33dfda31fa3084055e2d490bc7fa32997/crates/arroyo-connectors/arroyo-connector-filesystem/src/config.rs)) does not expose custom REST headers (e.g., `X-Iceberg-Access-Delegation: client-managed`).
3. **`v0.16.0` missing `s3.session-token` mapping (already fixed on `master` via #1163):**
   - `v0.16.0` (`34e04bda`): [`crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs#L33-L38`](https://github.com/ArroyoSystems/arroyo/blob/34e04bda840d9bcd4e1e9dadb7a222a64a7d4b03/crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs#L33-L38) (4 entries) vs `master` (`3f8addb3`): [`#L35-L41`](https://github.com/ArroyoSystems/arroyo/blob/3f8addb33dfda31fa3084055e2d490bc7fa32997/crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs#L35-L41) (5 entries including `("s3.session-token", "aws_session_token")`).

### Suggested Fix & Patch Draft

1. Fix `our_config.remove("s3.path-style-access")` → `config.remove("s3.path-style-access")` on `master`.
2. When user `storage_options` explicitly provides `aws_access_key_id` (or `access_key_id`) without also providing a session token, strip any catalog-vended `aws_session_token` from `our_config` (and consider supporting `header.*` / `X-Iceberg-Access-Delegation` on `IcebergRestCatalog` or clearing `s3.session-token` in `ArroyoStorageFactory` when static user keys override catalog keys).
3. If a `v0.16.1` patch release is planned before `v0.17.0`, backport `("s3.session-token", "aws_session_token")` alongside the `config.remove("s3.path-style-access")` fix.

#### Patch Draft against `master` (`3f8addb33dfda31fa3084055e2d490bc7fa32997`)

*(Uncompiled draft for review; not forked or PR'd automatically.)*

```diff
diff --git a/crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs b/crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs
--- a/crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs
+++ b/crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs
@@ -348,7 +348,7 @@ impl IcebergTable {
             }
         }
 
-        if let Some(path_style) = our_config.remove("s3.path-style-access") {
+        if let Some(path_style) = config.remove("s3.path-style-access") {
             let path_style = path_style.to_lowercase();
             let enabled = path_style == "true" || path_style == "t" || path_style == "1";
             our_config.insert(
@@ -357,6 +357,17 @@ impl IcebergTable {
             );
         }
 
+        let user_sets_static_key = storage_options.contains_key("aws_access_key_id")
+            || storage_options.contains_key("access_key_id");
+        let user_sets_token = storage_options.contains_key("aws_session_token")
+            || storage_options.contains_key("aws_token")
+            || storage_options.contains_key("session_token")
+            || storage_options.contains_key("token");
+        if user_sets_static_key && !user_sets_token {
+            // Do not pair user-supplied static credentials with a catalog-vended STS token.
+            our_config.remove("aws_session_token");
+        }
+
         storage_options.into_iter().for_each(|(k, v)| {
             our_config.insert(k, v);
         });
```

#### Backport Reference Diff for `v0.16.x` (`34e04bda840d9bcd4e1e9dadb7a222a64a7d4b03`, if a `v0.16.1` release is cut)

```diff
diff --git a/crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs b/crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs
--- a/crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs
+++ b/crates/arroyo-connectors/src/filesystem/sink/iceberg/mod.rs
@@ -30,11 +30,12 @@ use std::time::Duration;
 use tracing::{debug, info};
 use uuid::Uuid;
 
-const CONFIG_MAPPINGS: [(&str, &str); 4] = [
+const CONFIG_MAPPINGS: [(&str, &str); 5] = [
     ("s3.region", "aws_region"),
     ("s3.endpoint", "aws_endpoint"),
     ("s3.access-key-id", "aws_access_key_id"),
     ("s3.secret-access-key", "aws_secret_access_key"),
+    ("s3.session-token", "aws_session_token"),
 ];
 
 const ARROYO_COMMIT_ID: &str = "arroyo.commit-id";
@@ -311,7 +312,7 @@ impl IcebergTable {
             }
         }
 
-        if let Some(path_style) = our_config.remove("s3.path-style-access") {
+        if let Some(path_style) = config.remove("s3.path-style-access") {
             let path_style = path_style.to_lowercase();
             let enabled = path_style == "true" || path_style == "t" || path_style == "1";
             our_config.insert(
```
