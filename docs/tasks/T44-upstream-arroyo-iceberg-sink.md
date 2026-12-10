# T44 上游贡献：Arroyo Iceberg sink 的 path-style 与 STS token 修复

- **上游：** `ArroyoSystems/arroyo`，issue [ArroyoSystems/arroyo#1244](https://github.com/ArroyoSystems/arroyo/issues/1244)（我们 2026-12-07 提交，至今无回复）
- **前置：** 无
- **机器：** 编译和测试在开发机 `rdl-dev2` 上（目录 `~/work/upstream/arroyo`）。Arroyo 工作区较大，编译前先看 `df -h ~`，剩余不足 25 GB 时停下。`rdl-dev3` 在 T37 期间独占，不要使用。
- **本仓库可改动：** `docs/upstream/arroyo-1244-pr.md`（新增，PR 描述草稿）、`docs/upstream/README.md`（第 5 行状态）、`docs/reports/T44.md`。

## 背景

T10 用 Arroyo 写 Lakekeeper（下发 STS 凭据、`path-style-access: true`）加 RustFS 时发现问题，issue #1244 记录了三个：

1. `master` 上的 `IcebergTable::get_storage_provider()` 写成了 `our_config.remove("s3.path-style-access")`，应为 `config.remove(...)`。catalog 下发的 path-style 设置因此被静默丢弃。
2. 用户显式给了静态的 `storage.aws_access_key_id` / `aws_secret_access_key`，而 catalog 又下发了 `s3.session-token` 时，静态密钥会和下发的 token 混用，S3 返回 400（`invalid token2`）。
3. v0.16.0 缺 `s3.session-token` 映射。`master` 上已由 #1163 修复，本卡不处理。

issue 正文里有一份未经测试的补丁草稿，可以参考，但以上游当前 `master` 为准。

## 步骤

1. **先读上游的规则：** `CONTRIBUTING.md`、`.github` 下的 PR 模板（如有）。有 AI 辅助贡献要求的照做，并在报告中写明。
2. **核对现状：** 在上游最新 `master` 上确认问题 1、2 仍在，查看是否已有相关 PR。已修复或已有人在做时，停下汇报。
3. **实现，范围只限问题 1 和 2：**
   - 问题 1：改为从 `config` 读取 `s3.path-style-access`。
   - 问题 2：用户显式给了静态 access key 但没给 session token 时，不能再带上 catalog 下发的 `aws_session_token`。要同时处理 object store 配置，以及传给 `RestCatalogBuilder` 的属性。
   - 是否让 `IcebergRestCatalog` 支持自定义请求头（例如 `X-Iceberg-Access-Delegation: client-managed`）属于新功能，**本卡不做**，只在 PR 描述里提一句可作为后续改进。
4. **测试：**
   - 为配置合并逻辑补单元测试：path-style 被正确读取；静态密钥无 token 时 token 被去掉；静态密钥加 token 时保留用户的 token；只用下发凭据时保留 token。如果现有代码结构难以单测，可以把合并逻辑抽成小函数，但改动要尽量小。
   - **端到端验证（尽量做）：** 在 `rdl-dev2` 上，用本仓库的 R 栈（Lakekeeper + RustFS，`rdl up`）加上上游 `master` 自己构建的 Arroyo，跑 issue 里的 Case A、Case B，确认都能提交 Iceberg 快照。构建镜像太重时，可以改用上游提供的本地运行方式。做不了就写“未验证”并说明原因，不阻塞本卡。所有 Docker 操作在 `rdl-dev2` 本机 `flock /tmp/rdl-docker.lock` 内，锁内最后一步清理。
5. **上游检查：** 按 `CONTRIBUTING.md` 跑完要求的检查（如 `cargo fmt`、`cargo clippy`、相关 crate 的测试），输出摘要写进报告。
6. **PR 描述草稿：** 写到 `docs/upstream/arroyo-1244-pr.md`，英文，引用 #1244（说明修复其中第 1、2 点；第 3 点 `master` 已由 #1163 修复），写明改动、测试和端到端结果。
7. **停在这里：** 不要 fork、不要推送、不要开 PR、不要在 GitHub 上留言。报告中写明本地分支名和提交号，由开发者审阅后决定。

## 验收

| 项 | 标准 |
| --- | --- |
| 上游规则 | 报告列出要求及满足方式 |
| 实现 | 问题 1、2 修复，其他行为不变 |
| 测试 | 新增单元测试通过；上游要求的检查通过 |
| 端到端 | Case A、B 能提交快照，或写明未验证的原因 |
| 交付物 | 本地分支（未推送）、PR 描述草稿、`docs/reports/T44.md` |

## 停止规则

- 上游已修复或已有 PR：停下汇报。
- 修复问题 2 必须改公共配置接口或新增配置项：停下汇报，附方案。
- 磁盘不足 25 GB：停下汇报。

## 交付

- 本仓库一个 PR，分支 `task/T44-upstream-arroyo-iceberg-sink`，只含文档。
- 上游改动只留在 `rdl-dev2:~/work/upstream/arroyo` 的本地分支上。
- PR 合并后删除上游目录的 `target`。
