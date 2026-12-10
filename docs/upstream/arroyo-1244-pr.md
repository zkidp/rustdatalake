> **已提交：** 2026-12-11 以 [ArroyoSystems/arroyo#1247](https://github.com/ArroyoSystems/arroyo/pull/1247) 提交（开发者批准；从 `zkidp/arroyo:fix/iceberg-path-style-and-sts-token` 推送）。实际使用的 PR 正文由协调者压缩改写，比下文草稿短，内容一致。

# Arroyo PR（已提交）：修复 Iceberg Sink 的 `s3.path-style-access` 读取与静态凭据 STS Token 冲突（对应 #1244）

> **开发者审阅信息（请勿粘贴进上游 PR 正文）**
> - **上游仓库：** `ArroyoSystems/arroyo`
> - **对应 issue：** [ArroyoSystems/arroyo#1244](https://github.com/ArroyoSystems/arroyo/issues/1244)（截至 2026-12-10 仍为 `OPEN`，无回复、无 assignee、无相关 PR）
> - **本地仓库位置：** `rdl-dev2:~/work/upstream/arroyo`（未 fork、未推送、未开 PR、未在 GitHub 留言）
> - **本地分支：** `fix/iceberg-path-style-and-sts-token`
> - **基于上游 `master`：** `aa8ed73564c7944ce6c6c99c87178c698ef629ed`（`Fix missed state machine recovery cases (#1245)`）
> - **本地提交：** `86742c8a1cef3ce1c314d755f996f9aca07994a7`（作者 `zkidp <108588327+zkidp@users.noreply.github.com>`）
> - **改动文件：**
>   - `crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs`
>   - `crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/storage.rs`
> - **原始验证归档：** `rdl-dev:/mnt/nas/rustdatalake/T44/`（含 `checks.log`、`e2e_summary.json`、`case_a_table.json`、`case_b_table.json`、`arroyo.log`、`lakekeeper.log`、`86742c8a.patch`）
> - **合并后清理：** 本任务 PR 合并后删除 `rdl-dev2:~/work/upstream/arroyo/target`。

---

## PR Title

```text
Fix Iceberg sink path-style lookup and static credential STS token handling
```

## PR Body

````markdown
## Summary

Fixes items 1 and 2 of #1244 (item 3, mapping `s3.session-token` -> `aws_session_token` in `CONFIG_MAPPINGS`, is already fixed on `master` via #1163):

1. **Read `s3.path-style-access` from the catalog config map instead of `our_config`:**
   In `IcebergTable::get_storage_provider()`, `our_config.remove("s3.path-style-access")` always returned `None` because `our_config` only holds keys already mapped to `aws_*` names through `CONFIG_MAPPINGS`. Switching to `catalog_config.remove("s3.path-style-access")` ensures catalog-advertised path-style settings are translated into `virtual_hosted_style_request` for the `StorageProvider`.
2. **Do not pair user-supplied static S3 credentials with a catalog-vended STS session token:**
   When a REST catalog (such as Lakekeeper with `sts-enabled: true`) vends temporary STS credentials (`s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`) and a user explicitly supplies static S3 keys via `storage.aws_access_key_id` / `storage.aws_secret_access_key` (or `access_key_id` / `secret_access_key`) without a session token:
   - On the `StorageProvider` path (Parquet data uploads), `merge_storage_provider_config()` now drops the catalog-vended `aws_session_token` when the user supplies an access key without a session token (and removes canonical catalog keys when the user overrides them via `object_store` aliases such as `access_key_id` or `session_token`, avoiding non-deterministic `HashMap` key collisions).
   - On the `RestCatalog` / `FileIO` path (Iceberg metadata and manifest writes), `iceberg-catalog-rest` merges `LoadTableResult.config` with `user_config.props`, which left the catalog's `s3.session-token` intact alongside the user's static keys and caused S3 to reject manifest writes with HTTP 400 (`invalid token2`). `IcebergTable::initialize_catalog()` now maps user credential aliases into `RestCatalogBuilder` `props` and configures `ArroyoStorageFactory` with `strip_session_token = true` when the user supplied static credentials without a session token, so `ArroyoStorageFactory::build()` strips the stale `s3.session-token` after catalog/user property merging.
   - When the user supplies both static keys and their own session token (`aws_session_token` / `aws_token` / `session_token` / `token`), the user's token is preserved on both paths.
   - When the user relies solely on catalog-vended credentials, the catalog's `s3.session-token` and `s3.path-style-access` are preserved unchanged.

No public configuration schema or SQL options were changed. As a potential follow-up improvement, exposing custom REST headers on `IcebergRestCatalog` (such as `X-Iceberg-Access-Delegation: client-managed`) could also let callers explicitly opt out of credential vending at the catalog API layer.

## Changes

- `crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/mod.rs`:
  - Extract small helpers `should_strip_catalog_session_token`, `catalog_storage_props`, and `merge_storage_provider_config`.
  - Fix `s3.path-style-access` lookup to read from `catalog_config` instead of `our_config`.
  - Strip catalog-vended `aws_session_token` when the user provides static credentials without a session token, and handle `object_store` credential aliases consistently in both `initialize_catalog()` and `get_storage_provider()`.
  - Add 4 unit tests covering path-style lookup, static credentials without token, static credentials with user token (including aliases), and catalog-vended credentials only.
- `crates/arroyo-connectors/arroyo-connector-filesystem/src/sink/iceberg/storage.rs`:
  - Add `#[serde(default)] strip_session_token: bool` and `resolve_props()` to `ArroyoStorageFactory`, removing `s3.session-token` after catalog/user property merge when static user credentials are supplied without a token.

## Testing

### Unit Tests & Checks

Run on Linux x86_64 with the pinned Rust `1.99.1` toolchain (`rust:1.99.1-slim-trixie` container):

- `cargo fmt -- --check`: passed
- `cargo test -p arroyo-connector-filesystem --lib --all-features`: passed (`59 passed; 0 failed; 0 ignored`), including the 4 new tests:
  - `sink::iceberg::tests::test_merge_storage_provider_config_reads_path_style_access`
  - `sink::iceberg::tests::test_static_credentials_without_token_strips_catalog_session_token`
  - `sink::iceberg::tests::test_static_credentials_with_user_token_preserves_user_token`
  - `sink::iceberg::tests::test_vended_credentials_only_preserves_catalog_session_token`
- `cargo clippy -p arroyo-connector-filesystem --no-deps --all-features --all-targets -- -D warnings`: passed (0 warnings)

### End-to-End Verification

Built `target/debug/arroyo` from this branch and ran `arroyo cluster` (SQLite state DB) against Lakekeeper `v0.15.1` (`sts-enabled: true`, `path-style-access: true`) + RustFS `1.0.7` (S3-compatible object store) with both pipelines from #1244 (`impulse` at 10 events/s, `rolling_policy.interval = '15s'`):

- Verified Lakekeeper vended `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`, `s3.endpoint`, `s3.region`, and `s3.path-style-access = "true"` in `LoadTableResult.config`.
- **Case A (explicit static `storage.aws_access_key_id` + `storage.aws_secret_access_key`, no session token):** Job stayed `Running` with `0` errors and committed 2 Iceberg snapshots (`303` records across `2` Parquet data files) — no longer failing with HTTP 400 `invalid token2` on manifest write.
- **Case B (no static credentials, no manual `virtual_hosted_style_request` / endpoint / region override):** Job stayed `Running` with `0` errors and committed 2 Iceberg snapshots (`303` records across `2` Parquet data files) using Lakekeeper's vended STS credentials and `s3.path-style-access`.

## AI Disclosure

An AI coding assistant was used to help draft the code changes, unit tests, and this PR description. All changes were reviewed, compiled, unit-tested, and end-to-end verified against Lakekeeper + RustFS.
````
