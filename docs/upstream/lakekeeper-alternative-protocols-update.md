# 上游问题 #10：只改 `allow-alternative-protocols` 也必须重传存储凭据

> **开发者说明**
> - **上游仓库：** `lakekeeper/lakekeeper`
> - **来源：** T28 `--allow-alternative-schemes`（`docs/tasks/T28-migrate-validate.md` 第 3 步）。触发了任务卡停止规则“更新接口不能只改 `allow-alternative-protocols`（例如要求重传凭据）”；开发者 2026-12-09 决定允许 `rdl` 重传它自己的 RustFS 凭据（见 `docs/reports/T28.md`）。
> - **影响：** 易用性，有绕过办法：调用方读回完整 profile，只改这一个字段，再连同凭据一起提交。调用方因此必须持有 warehouse 的存储密钥。漏传凭据时：存储需要凭据的，请求在 `validate_access` 阶段失败（报存储错误，不提示缺凭据，warehouse 不变）；存储不用凭据也能访问的（例如靠环境或实例角色），请求成功，原凭据被清空。“带凭据提交整份 profile”这条路已在 `it_migrate_validate`（2026-12-09，`rdl-dev`）实测成功：更新后读回的 profile 除该字段外与原来一致，`rdl init` 复查通过；“漏传凭据”的两种情形来自读源码，没有实测（测试里不会故意清掉凭据）。
> - **查重（2026-12-09）：** `gh search issues --repo lakekeeper/lakekeeper "allow-alternative-protocols"` 找到 [#843](https://github.com/lakekeeper/lakekeeper/issues/843)「feat(warehouse): update alternative-protocols endpoint」，正是这个需求。它在 2026-12-02 被维护者关闭，回复是“可以用 Update Storage Profile 接口（`POST /management/v1/warehouse/{id}/storage`）连同存储凭据一起提交；如果仍需要专门的开关请 reopen”。`gh search issues "storage credential update"`、`gh search prs "storage profile update credential"` 没有找到“不传凭据时保留原凭据”的 issue 或 PR（只有已合并的 [#1936](https://github.com/lakekeeper/lakekeeper/pull/1936) 校验接口，无关）。v0.15.1 是最新发布版。
> - **形式：** 按 AGENTS.md，已有相同 issue，起草为 #843 下的一条**评论**（请求 reopen），不新开 issue。
> - **状态：** 已评论（2026-12-10，[#843 评论](https://github.com/lakekeeper/lakekeeper/issues/843#issuecomment-7557434130)）。原状态：草稿就绪（评论）。提交前如需实测“漏传凭据”的行为，按下面的复现步骤在一次性的 Lakekeeper 上跑一遍，把响应补进 Evidence 一节。

---

## Comment on lakekeeper/lakekeeper#843

Thanks for the pointer to `POST /management/v1/warehouse/{id}/storage`. We implemented it that way in a migration tool (HMS + MinIO → Lakekeeper, for `s3a://` tables). We would still like to ask to reopen this: flipping one boolean through that endpoint requires the caller to hold the warehouse's storage secret, and leaving the credential out does not keep the existing one.

**Environment:** Lakekeeper v0.15.1 (Postgres catalog, S3-compatible storage with an access-key credential), 4-core Intel N100, Ubuntu 22.04, Docker 29.

**What the endpoint does in v0.15.1**

- `UpdateWarehouseStorageRequest` documents: "The existing credential is not re-used. If no credential is provided, we assume that this storage does not require credentials." ([`api/management/v1/warehouse/mod.rs` L253–L266](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/api/management/v1/warehouse/mod.rs#L253-L266))
- `update_storage` passes `secret_id = None` on to the catalog when no credential is sent ([L1829–L1845](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/api/management/v1/warehouse/mod.rs#L1829-L1845)), and the Postgres store runs `UPDATE warehouse SET storage_profile = $1, storage_secret_id = $2` ([`lakekeeper-storage-postgres/src/warehouse.rs` L924–L950](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper-storage-postgres/src/warehouse.rs#L924-L950)), so the stored secret is cleared.
- `S3Profile::update_with` keeps only `storage-layout` and an already-`true` `allow-alternative-protocols` from the old profile; every other field comes from the request ([`service/storage/s3.rs` L442–L465](https://github.com/lakekeeper/lakekeeper/blob/v0.15.1/crates/lakekeeper/src/service/storage/s3.rs#L442-L465)). So the caller must also round-trip the whole profile.

**Minimal reproduction** (no rustdatalake involved; an S3 warehouse created with an access-key credential):

```sh
LK=http://localhost:8181
WH=$(curl -s $LK/management/v1/warehouse | jq -r '.warehouses[] | select(.name=="lake") | ."warehouse-id"')
# 1. Send the current profile back with only the flag changed, without a credential:
curl -s $LK/management/v1/warehouse/$WH | jq '{"storage-profile": (."storage-profile" + {"allow-alternative-protocols": true})}' \
  | curl -s -X POST -H 'Content-Type: application/json' -d @- $LK/management/v1/warehouse/$WH/storage
# 2. The warehouse now has no credential:
curl -s $LK/management/v1/warehouse/$WH | jq '."storage-credential-type"'
```

Expected: the flag changes and the existing credential is kept. Actual, reading the code above: the new profile is validated without any credential. If the storage needs one, step 1 fails in `validate_access` with a storage access error that does not say the credential is missing, and nothing changes. If the storage can be reached without it (for example through ambient credentials), step 1 succeeds and the stored secret is removed.

**Evidence:** sending the full profile with only `allow-alternative-protocols` flipped, together with the access-key credential, works on v0.15.1: the profile read back afterwards differs only in that field, and the credential type is unchanged (our end-to-end test, which then registers and queries an `s3a://` table). The behaviour without a credential described above is from reading the code; we did not drop the credential on purpose in our tests.

**Why it matters:** the operator who turns on alternative protocols for a migration is often not the one who holds the storage secret (it may live only in a secret store). Today they must fetch the secret to change an unrelated boolean, and a script that forgets it either fails with a misleading storage error or silently replaces the configured credential.

**Suggestions** (any one would solve it):

1. When `storage-credential` is omitted, keep the existing secret, and accept an explicit `"storage-credential": null` (or a flag) to remove it. This matches what most callers expect from an update.
2. A dedicated endpoint as this issue proposed, e.g. `POST /management/v1/warehouse/{id}/storage/alternative-protocols` with `{"enabled": true}`, returning 400 for non-S3 profiles.
3. At minimum, return a 400 that names the missing credential when the warehouse has one and the request has none.
