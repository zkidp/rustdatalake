# RustFS PR 草稿：STS 会话策略接受标准六段式 AWS KMS ARN（对应 #10245）

> **已提交：** 2026-12-12 以 [rustfs/rustfs#10309](https://github.com/rustfs/rustfs/pull/10309) 提交（提交 `8055b9ee`）。下文“未推送、待审阅”等为起草时的状态。

- **本地分支：** `rdl-dev2:~/work/upstream/rustfs` 上的 `fix/kms-arn-session-policy`（未 fork、未推送、未开 PR）。
- **基线提交：** `origin/main` `9ce140a8ba97036654dbcef8c0eeb5dcd5e11e06`（`fix(replication): stop retrying rejected expired retention (#10271)`）。
- **本地提交：** `8055b9eebf86560a3b0adae515652fa53346a715`（作者 `zkidp`，`108588327+zkidp@users.noreply.github.com`）。
- **对应 issue：** [rustfs/rustfs#10245](https://github.com/rustfs/rustfs/issues/10245)（2026-12-10 提交，开放，无评论、无关联 PR；`loverustfs` 机器人自动分配并贴 `S-reproducing` 标签）。
- **设计取舍：** 接受标准六段式 KMS ARN（`arn:<partition>:kms:<region>:<account>:<resource>`，`partition` 为 `aws` / `aws-cn` / `aws-us-gov`，`region` 与 `account` 可为空、`*` 或合法具体/通配值），在 `Resource::try_from` 中校验后丢弃 partition/region/account，归约为现有的 `Resource::Kms(suffix)` 并按规范前缀 `arn:aws:kms:::` 序列化。与请求侧 `RequestedKmsKey::parse` 一致，不改变 `pub enum Resource` 签名与策略匹配语义，也使持久化策略和 JWT 会话声明如实反映 RustFS 单一扁平 KMS 命名空间的实际执行边界。
- **原始验证输出归档：** `rdl-dev:/mnt/nas/rustdatalake/T43/`（含失败前/修复后测试日志、`rustfs-iam` 日志、`session_policy` 测试日志、本地构建 `rustfs:t43-local` 的 `curl --aws-sigv4` 脱敏复现日志、守卫脚本日志以及补丁 `8055b9e-fix-policy-kms-arn.patch`）。
- **提交前待开发者确认：**
  1. 按上游 `AGENTS.md` 的 “Issue Fixes and External Regression Coverage” 规则，请决定 `rustfs/auto-testing` 回归覆盖项（增加/扩展用例、引用已有用例、或写明 `Skipped` 理由），并据此替换下方正文中的 `**auto-testing regression coverage**` 行；
  2. 若为首次向 `rustfs/rustfs` 提 PR，开 PR 后需按模板底部提示在 PR 下评论 `I have read and agree to the CLA.`。
- **状态：** 本地提交就绪，待开发者审阅后推送到 `zkidp/rustfs` 并开 PR。

标题：

```
fix(policy): accept standard six-part AWS KMS ARNs
```

正文：

````markdown
## Related Issues

Fixes #10245

## Summary of Changes

RustFS's IAM policy resource parser (`crates/policy/src/policy/resource.rs`) previously accepted only the compact empty-region, empty-account KMS prefix `arn:aws:kms:::`. AWS-compatible clients and Iceberg catalogs such as Apache Polaris generate standard six-part AWS KMS ARNs (for example `arn:aws:kms:us-east-1:123456789012:key/*`) in STS `AssumeRole` session policies, causing `AssumeRole` to fail with HTTP 400 (`InvalidRequest`: `invalid resource, type: 'unknown'`).

This change adds `parse_kms_arn_suffix` (with `kms_region_is_valid` and `kms_account_is_valid`) in `crates/policy/src/policy/resource.rs` and wires it into `TryFrom<&str> for Resource`:

- Accepts `arn:<partition>:kms:<region>:<account>:<resource>` for AWS partitions `aws`, `aws-cn`, and `aws-us-gov`, alongside the existing `arn:aws:kms:::` compact form.
- Allows `<region>` to be empty, `*`, `?`, or a lowercase ASCII / digit / `-` / `*` / `?` pattern without leading, trailing, or consecutive hyphens.
- Allows `<account>` to be empty or ASCII digits / `*` / `?`.
- Preserves existing validation in `Resource::is_valid()` for `<resource>` (`*`, `key/<id>` without `/` or `\`, and `alias/<name>` without `\`), including policy variables such as `key/${aws:username}` that contain `:`.
- Rejects unsupported partitions, missing or extra ARN segments, invalid region/account characters, and invalid resource suffixes with explicit `IamError::InvalidResource` errors; leaves `*`, S3, and S3 Vectors resource parsing unchanged.
- Normalizes accepted KMS ARNs to `Resource::Kms(suffix)` (serializing with `Resource::KMS_PREFIX = "arn:aws:kms:::"`) instead of storing partition/region/account. RustFS operates a single flat KMS key namespace and request-side `RequestedKmsKey::parse` in `crates/policy/src/policy/statement.rs` already strips partition, region, and account from incoming key ARNs. Normalizing at parse time keeps `pub enum Resource` and policy evaluation semantics unchanged while ensuring persisted policies and encoded STS session claims accurately reflect the effective enforcement scope.
- Updates `docs/operations/kms-per-key-authorization.md` to document standard six-part KMS ARN acceptance and canonical normalization.

## Verification

Tested commit: `8055b9eebf86560a3b0adae515652fa53346a715` on top of `origin/main` (`9ce140a8ba97036654dbcef8c0eeb5dcd5e11e06`), Linux x86_64 (`rustc 1.100.1` for host crate checks; `Dockerfile.source` builder `rust:1.99.1-trixie` for binary/Docker checks).

1. **Failing-before / passing-after unit tests (`rustfs-policy`):**
   - Before the parser change (new unit tests added on `9ce140a8`): `cargo test -p rustfs-policy --lib test_kms_resource` failed with 17 failures (`PolicyError(InvalidResource("unknown", "arn:aws:kms:us-east-1:123456789012:..."))`, 37 existing/negative cases passed).
   - After the fix: `cargo test -p rustfs-policy` passed completely (806 unit tests passed, 1 pre-existing ignored; `bucket_iam_authz_matrix`: 3 passed; `policy_eval_proptest`: 9 passed, including new property tests `standard_kms_arn_normalizes_and_round_trips` and `malformed_kms_arn_input_is_rejected_without_panic`; `policy_is_allowed`: 53 passed; `quantified_negation`: 7 passed).
   - `cargo fmt --all --check` and `cargo clippy -p rustfs-policy --all-targets -- -D warnings`: clean.

2. **IAM and STS session-policy verification:**
   - `cargo clippy -p rustfs-iam --all-targets -- -D warnings`: clean.
   - `cargo test -p rustfs-iam`: 494 passed, 1 failed under plain parallel `cargo test` (`oidc::runtime::recovery_tests::recovery_logs_failure_reasons_without_repeating_warnings` due to global tracing subscriber interference without `cargo-nextest`); re-running that test in isolation passed (`1 passed; 0 failed`).
   - `cargo test --locked --target x86_64-unknown-linux-gnu -p rustfs --lib session_policy -- --nocapture` (run in `Dockerfile.source` `builder` stage with `CARGO_PROFILE_DEV_DEBUG=0`): 11 passed, 0 failed, including the new `admin::service::session_policy::tests::session_policy_accepts_standard_kms_arn` verifying standard/wildcard/multi-partition KMS ARN acceptance, canonical normalization inside the base64url JWT claim, round-trip through `Policy::parse_config`, and `InvalidRequest` rejection of malformed KMS ARNs.

3. **End-to-end Docker build & live STS `curl --aws-sigv4` reproduction:**
   - Built local image from `Dockerfile.source` at the exact working tree (`docker buildx build --file Dockerfile.source --tag rustfs:t43-local --load .`, image ID `sha256:ca40daa03b179c87bdc820708485512673ec109b1a26c3fff8d80b50dce1fcc6`) and ran `curl --aws-sigv4 aws:amz:us-east-1:sts` `AssumeRole` against `http://127.0.0.1:9000/` with a Polaris-style session policy (`s3:GetObject` on `arn:aws:s3:::warehouse/*` + `kms:Decrypt` on each KMS ARN):
     - `arn:aws:kms:us-east-1:123456789012:key/*` -> HTTP 200, `<AssumeRoleResponse>` with temporary credentials (`<AccessKeyId><REDACTED></AccessKeyId>`, `<SecretAccessKey><REDACTED></SecretAccessKey>`, `<SessionToken><REDACTED></SessionToken>`).
     - `arn:aws:kms:::key/*` -> HTTP 200, `<AssumeRoleResponse>` with temporary credentials.
     - `arn:aws-us-gov:kms:us-gov-west-1:123456789012:key/*` -> HTTP 200, `<AssumeRoleResponse>` with temporary credentials.
     - `arn:aws:kms:*:*:key/*` -> HTTP 200, `<AssumeRoleResponse>` with temporary credentials.
     - `arn:aws:kms:us-east-1:not-an-account:key/*` -> HTTP 400 `InvalidRequest` (`invalid resource, type: 'kms', pattern: 'arn:aws:kms:us-east-1:not-an-account:key/*'`).

4. **Repository guards & doc checks:**
   - Passed: `make fmt-check`, `make tokio-io-uring-check`, `make extension-schema-check`, `make bucket-engine-boundaries-check`, `make body-cache-whitelist-check`, `make release-feature-boundary-check`, `make test-count-ratchet-check`, `make test-seams-check`, `make test-retirements-check`, `make fips-wording-check`, `make embedded-secrets-check`, `make test-wiring-check`, `make doc-paths-check`, `make planning-docs-check`, and `git diff --check`.
   - Not validated locally: ripgrep-dependent guard scripts (`unsafe-code-check`, `architecture-migration-check`, `logging-guardrails-check`, `error-other-ratchet-check`, `s3s-footprint-check`), which fail in the local test environment because `rg` is not installed, `cargo-nextest` (plain `cargo test` used locally), and workspace-wide `make clippy-check` / `e2e_test` (left to CI). Remaining risk is low because the production edit is confined to `crates/policy/src/policy/resource.rs`, introduces no `unsafe` or logging changes, and was verified through `rustfs-policy`, `rustfs-iam`, `rustfs` `session_policy` unit tests, and a live `Dockerfile.source` build.

5. **Adversarial review verdicts (IAM/KMS high-risk tier):**
   - **Correctness:** No findings; partition/region/account/suffix boundaries and policy-variable colons (`key/${aws:username}`) trace cleanly and leave non-KMS branches unchanged.
   - **Security:** No findings; parser fails closed on invalid partitions/regions/accounts/suffixes without panics, preserves Deny-first and alias fail-closed semantics, and includes proptests covering arbitrary untrusted inputs alongside existing `policy_ingress` fuzzing.
   - **Compatibility:** No findings; `pub enum Resource` and compact `arn:aws:kms:::` behavior are unchanged, and docs were updated to remove a contradictory sentence about ARN patterns.
   - **Test coverage:** No findings; regression fails before and passes after across unit, policy evaluation, property, STS session-policy, and live SigV4 `AssumeRole` tests.

**auto-testing regression coverage** Skipped — covered by unit, property, and STS session-policy tests in `rustfs/rustfs` plus live `curl --aws-sigv4` verification; reviewer/maintainer can confirm if an `auto-testing` STS case is also desired.

## Impact

- **User-facing & compatibility:** STS `AssumeRole` session policies and IAM identity policies can now use standard six-part AWS KMS ARNs (`arn:aws:kms:<region>:<account>:<resource>`, plus `aws-cn` and `aws-us-gov` partitions and `*`/`?` wildcards), unblocking AWS-compatible clients such as Apache Polaris credential vending against RustFS STS.
- **Canonicalization tradeoff:** Partition, region, and account segments in KMS resource ARNs are validated at parse time and discarded so `Resource::Kms` serializes canonically with `arn:aws:kms:::`. Existing compact `arn:aws:kms:::` policies, `pub enum Resource`, and KMS matching semantics are completely unchanged; equivalent standard and compact ARNs in the same `ResourceSet` deduplicate to one entry.
- **Documentation:** Updated `docs/operations/kms-per-key-authorization.md` and `Resource::KMS_PREFIX` rustdoc to document standard KMS ARN acceptance and canonical normalization.
- **Rollback:** Reverting this commit cleanly restores the prior `arn:aws:kms:::`-only parser with no persisted-format migration (all serialized policies already use `arn:aws:kms:::`).

## Additional Notes

N/A
````
