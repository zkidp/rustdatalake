# T43 上游贡献：RustFS STS 会话策略接受标准 KMS ARN

- **上游：** `rustfs/rustfs`，issue [rustfs/rustfs#10245](https://github.com/rustfs/rustfs/issues/10245)（我们 2026-12-10 提交）
- **前置：** 无
- **机器：** 编译和测试在开发机 `rdl-dev2` 上（目录 `~/work/upstream/rustfs`，不在 `~/work/rustdatalake-*` 下）；`rdl-dev3` 在 T37 期间独占，不要使用。
- **本仓库可改动：** `docs/upstream/rustfs-sts-session-policy-kms-arn.md`（追加“PR 准备”一节）、`docs/upstream/rustfs-10245-pr.md`（新增，PR 描述草稿）、`docs/upstream/README.md`（第 13 行状态）、`docs/reports/T43.md`。

## 背景

RustFS 的 IAM 策略资源解析（`crates/policy/src/policy/resource.rs`）只接受空 region、空账号的 `arn:aws:kms:::` 前缀。Apache Polaris 等工具在 STS `AssumeRole` 的会话策略里写的是标准的 `arn:aws:kms:<region>:<account>:key/*`，RustFS 因此返回 400，Polaris 无法通过 RustFS 的 STS 下发凭据（T39 发现）。

协调者提交前已在 `rdl-dev3` 上用 `curl --aws-sigv4` 复现：
- 标准 KMS ARN：返回 400；
- `arn:aws:kms:::key/*`：返回 200。

草稿 `docs/upstream/rustfs-sts-session-policy-kms-arn.md` 里有补丁思路，可以参考，但以上游当前代码为准。

## 步骤

1. **先读上游的规则：** `CONTRIBUTING.md`、根目录 `AGENTS.md` 和 `crates/policy` 下适用的 `AGENTS.md`、`.agents/references/implementation.md`、`.github/pull_request_template.md`。上游对 AI 辅助贡献有要求的，全部照做，并在报告中逐条写明怎么满足的。
2. **核对现状：** 在上游最新 `main` 上确认问题仍在，并查看 #10245 和相关 PR 是否已有人处理。已有人在做或已修复时，停下汇报。
3. **实现：**
   - 在 `Resource::try_from` 中，除了现有的 `arn:aws:kms:::` 简写，再接受 `arn:<partition>:kms:<region>:<account>:<resource>`。`partition` 取 `aws`、`aws-cn`、`aws-us-gov`；`region`、`account` 可以为空、为 `*` 或为具体值；`resource` 仍按现有规则校验（`*`、`key/<id>`、`alias/<name>`）。
   - **序列化和匹配语义：** 先读现有代码，弄清 `Resource::Kms` 的序列化（输出带前缀的字符串）和策略匹配是怎么用的。region、account 是丢弃还是保存要明确选一种，并说明理由。如果保存会牵动匹配逻辑，选最小改动的方案，在 PR 描述里写明取舍。
   - 不改其他资源类型的解析。
4. **测试：**
   - 在 `crates/policy` 里补单元测试，覆盖标准 ARN、带通配的 ARN、简写、三个 partition、非法格式仍报错，以及序列化往返。
   - 如果上游已有 STS 或会话策略的集成测试，补一个用标准 KMS ARN 的用例。
   - 在 `rdl-dev2` 上用上游自己的 Docker 构建起一个本地 RustFS，重跑 #10245 里的 `curl --aws-sigv4` 复现：标准 ARN 应返回 200 并拿到临时凭据，简写仍返回 200。把命令和结果写进报告；输出中不要打印密钥，`SecretAccessKey`、`SessionToken` 用占位符替换。
5. **上游检查：** 按 `CONTRIBUTING.md` 跑完它要求的全部检查（如 `make pre-commit` 或 `make fmt-check`、`make clippy-check`、`make test` 中适用的部分），输出摘要写进报告。
6. **PR 描述草稿：** 写到 `docs/upstream/rustfs-10245-pr.md`，英文，按上游 PR 模板填写，引用 #10245（`Fixes #10245`），说明改动、测试和复现结果。
7. **停在这里：** 不要 fork、不要推送、不要开 PR、不要在 GitHub 上留言。在报告里写明本地分支名和提交号，由开发者审阅后决定是否推送到 `zkidp/rustfs` 并开 PR。

## 验收

| 项 | 标准 |
| --- | --- |
| 上游规则 | 报告逐条列出 `CONTRIBUTING.md`、`AGENTS.md` 的要求及满足方式 |
| 实现 | 标准 KMS ARN 被接受，简写和其他资源类型行为不变 |
| 测试 | 新增单元测试通过；上游要求的检查全部通过 |
| 复现 | 本地构建的 RustFS 上，标准 ARN 返回 200 |
| 交付物 | 本地分支（未推送）、PR 描述草稿、`docs/reports/T43.md` |

## 停止规则

- 上游已有人修复或正在修复：停下汇报，附链接。
- 需要改动策略匹配语义或其他资源类型才能完成：停下汇报，附方案。
- 上游测试在未改动的 `main` 上就失败：记录失败项，不要修与本问题无关的测试。

## 交付

- 本仓库一个 PR，分支 `task/T43-upstream-rustfs-kms-arn`，只含文档：PR 描述草稿、跟踪表、报告。
- 上游改动只留在 `rdl-dev2:~/work/upstream/rustfs` 的本地分支上。
