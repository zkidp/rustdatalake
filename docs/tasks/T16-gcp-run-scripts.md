# T16 Google Cloud 云上基准脚本（闸门 G4）

- **里程碑：** M6
- **前置任务：** T14；脚本要等 G3 通过后才能执行（G3 已于 2026-12-07 通过，见 `docs/reports/T15.md`）
- **执行者：** 代理编写脚本；**开发者本人用自己的 Google Cloud 账号执行**。代理不得创建任何云资源，也不得执行任何会修改云上状态的 `gcloud` 命令。
- **范围：** `deploy/gcp/`（允许使用 shell 脚本和 `gcloud` CLI）、`deploy/gcp/README.md`。

## 目标

开发者用一条命令在 Google Cloud 上完成一轮正式基准：开虚拟机、跑测试、取回结果、删除虚拟机。总费用控制在 20 美元以内。

## 背景：为什么用 Google Cloud

原计划用 AWS。开发者有 Google 会员赠送的 10 美元 Google Cloud 赠金，于 2026-12-07 决定改用 Google Cloud。基准的四套栈都在一台虚拟机的 Docker 里运行，对象存储也在容器里，不依赖任何云厂商的托管服务，所以换云不影响结果的可比性。超出赠金的部分会从开发者绑定的支付方式扣费，因此费用控制仍按 20 美元总额执行，不以赠金为准。

## 规格（已定）

- 区域 `us-central1`，可用区默认 `us-central1-a`，可以通过参数改。
- 机型 **`c3-standard-8`**（8 vCPU、32 GB，Intel Sapphire Rapids，与原定 AWS m7i.2xlarge 同代同规格）。**按需实例，不用 Spot。** 与 `bench/profiles/cloud.toml` 的 8 核 / 28 GiB 预算对应。
- 启动盘 100 GB `pd-balanced`（c3 不支持 `pd-standard`），虚拟机删除时一并删除。
- 镜像用 Ubuntu 24.04 LTS 官方镜像族（项目 `ubuntu-os-cloud`、镜像族 `ubuntu-2404-lts-amd64`），不要写死镜像名。
- 每次运行都新开虚拟机，跑完立即删除。

## 要求

1. **`deploy/gcp/budget.sh`**：只需执行一次。
   - 用 `gcloud billing budgets create` 为开发者的结算账号创建预算：金额 20 美元，在实际花费达到 50%、75%（15 美元）、100% 时发邮件提醒。
   - 预算只统计本项目（`--filter-projects`），并且**不扣除赠金**（`--credit-types-treatment=exclude-all-credits`），让提醒反映真实消耗。
   - 结算账号 ID、项目 ID 从环境变量读取。默认提醒会发给结算账号管理员；如果开发者提供了额外的邮箱，通过 Cloud Monitoring 通知渠道添加，邮箱也只从环境变量读取。不要把任何 ID 或邮箱写进脚本或仓库。
2. **`deploy/gcp/run.sh`**：
   - **运行前检查**，任何一项不满足就拒绝运行：
     - `gcloud` 已登录，当前项目和区域正确，所需 API 已启用（Compute Engine、IAP）；
     - 本地工作区干净，且当前 commit 已推送到 `origin`（虚拟机要从 GitHub 拉取这个 commit）；
     - 该区域的 C3 CPU 配额至少还剩 8 个；
     - 按标签 `project=rustdatalake` 查不到残留的虚拟机、磁盘、防火墙规则或网络（有残留就提示先运行 `cleanup.sh`）；
     - **费用确认**：Google Cloud 没有简单的命令行可以查询本月已花费金额。脚本要打印结算页面的链接，要求开发者确认本月已花费低于 15 美元：可以交互输入 `yes`，也可以设置环境变量 `RDL_GCP_SPEND_CONFIRMED=1`。如果开发者已经配置了结算数据导出到 BigQuery，可以额外提供查询，但不能作为唯一的检查方式。
   - **网络隔离**：不要使用 `default` 网络，因为它自带对全网开放 22 端口的防火墙规则。为本次运行新建一个 VPC 网络和子网，只添加一条入站规则：允许 IAP 的地址段 `35.235.240.0/20` 访问 22 端口。所有操作都通过 `gcloud compute ssh/scp --tunnel-through-iap` 完成，不向公网开放端口。虚拟机需要外网访问来拉镜像和代码，可以使用临时外部 IP（入站仍只允许 IAP）。不要用 Cloud NAT，因为它按小时额外收费。
   - **最小权限**：虚拟机不挂载服务账号（`--no-service-account --no-scopes`）。结果通过 IAP 用 `gcloud compute scp` 取回，不创建 Cloud Storage 存储桶。
   - **标签**：所有资源打上标签 `project=rustdatalake` 和 `run-id=<时间戳>`。Google Cloud 的标签值只能用小写字母、数字、`-` 和 `_`，时间戳要用类似 `20261207t120000z` 的格式。防火墙规则和网络不支持标签的，在名称里带上 `rdl-<run-id>` 前缀，供 `cleanup.sh` 识别。
   - **在虚拟机上执行**：用启动脚本（`startup-script` 元数据）安装 Docker 和 Rust，拉取当前 commit 的代码，构建 release 版 `rdl`，执行 `rdl bench all --profile cloud`，跑完把结果目录打包。用 guest attributes 或标记文件报告进度和完成状态，`run.sh` 定期轮询并打印进度。
   - **硬性超时**：创建虚拟机时设置 `--max-run-duration=8h --instance-termination-action=DELETE`，到时间无论结果如何都由 Google Cloud 直接删除虚拟机。8 小时的依据：`cloud.toml` 要跑 SF1 和 SF10 两个规模；本机 4 核跑 SF1 约 50 分钟，SF10 的 J 栈可能需要数小时。
   - **结束时**：把结果下载到 `results/cloud/<run-id>/`，然后删除虚拟机、防火墙规则、子网和网络。用 `trap` 保证脚本中途退出或被 Ctrl-C 中断时也会执行清理。清理之后再按标签和名称前缀检查一遍，确认没有残留，并打印检查结果。
   - **结果记录**：在 `results/cloud/<run-id>/` 中额外保存一个 `run-info.json`，内容包括机型、区域、可用区、镜像的实际名称、CPU 型号（从虚拟机的 `/proc/cpuinfo` 取）、git commit、开始和结束时间。
3. **`deploy/gcp/cleanup.sh`**：按标签 `project=rustdatalake` 和名称前缀 `rdl-` 找出所有残留的虚拟机、磁盘、防火墙规则、子网和网络，列出后删除，供兜底使用。默认先列出再要求确认；提供 `--yes` 跳过确认。
4. **`deploy/gcp/README.md`**：
   - **前置条件**：安装 `gcloud` 并登录；新建一个专用项目，并关联结算账号；启用 Compute Engine、IAP 和 Billing Budget API；检查 C3 CPU 配额（新项目的默认配额可能不够）；赠金的金额、到期日和适用范围要到控制台的“结算 → 赠金”页面查看。
   - **预估费用**：从 Google Cloud 官方价格页面查 `c3-standard-8` 在 `us-central1` 的按需价格、100 GB `pd-balanced` 磁盘价格和临时外部 IP 价格，写明价格来源链接和查询日期。按单次 4 到 8 小时、加上一次复跑估算总价，预计在 10 美元左右，并说明赠金能抵扣多少。
   - **执行步骤**。
   - **出问题时如何手动清理**：`cleanup.sh` 的用法，以及在控制台确认没有残留资源的步骤。
5. **复跑**：用 `run.sh --repeat` 在一台新虚拟机上再跑一次，用于检查结果的可复现性：各栈热轮中位数的偏差不超过 15%。脚本只负责把两次结果放到同一个 `results/cloud/` 下；比较由开发者或 T17 完成。

## 验收（代理侧）

- 用 `shellcheck` 检查所有脚本，不能有警告。
- 提供 `run.sh --dry-run` 和 `cleanup.sh --dry-run`：只打印将要调用的 `gcloud` 命令，不实际执行。可以执行只读的 `gcloud` 命令（例如查询镜像族的最新镜像）；如果本机没有登录 `gcloud`，dry-run 也要能运行，这时用占位符代替查询结果。把 dry-run 的输出贴进报告。
- README 中的费用估算标明了数据来源和查询日期。
- 报告中列出 `run.sh` 会创建的全部资源，以及每一项资源由哪一步清理。

## 停止规则

- 任何需要真实执行 `gcloud` 写操作才能验证的部分，都交给开发者执行，代理不要执行。
- 如果 `c3-standard-8` 在 `us-central1` 不可用，或者有其他问题必须更换机型或区域，停下上报，由开发者决定。
- G4：累计费用（不扣除赠金）达到 20 美元时，开发者立即运行 `cleanup.sh` 并停止。
