# Google Cloud 云上正式基准运行指南（T16）

本目录包含在 Google Cloud 上一键执行 `rustdatalake` 正式云上基准（`rdl bench all --profile cloud`，TPC-H SF1 + SF10）的脚本：

| 文件 | 作用 |
| --- | --- |
| [`budget.sh`](./budget.sh) | 一次性创建 20 美元月度预算告警（不扣除赠金，50% / 75% / 100% 触发邮件） |
| [`run.sh`](./run.sh) | 运行前检查 → 建隔离 VPC/子网/IAP 防火墙与 `c3-standard-8` 按需虚拟机 → 轮询进度 → 通过 IAP 拉回结果并写 `run-info.json` → 自动清理并二次核验 |
| [`startup.sh`](./startup.sh) | 由 `run.sh` 通过 `startup-script` 元数据注入到 Ubuntu 24.04 LTS 虚拟机内执行的启动脚本 |
| [`cleanup.sh`](./cleanup.sh) | 兜底清理脚本：按标签 `project=rustdatalake` 与名称前缀 `rdl-` 查找并删除残留资源 |

> **安全与费用红线（闸门 G4）：** 代理只负责编写与 `--dry-run` 验证脚本，所有真实的 Google Cloud 写操作均由开发者本人使用个人账号执行。累计费用（**不扣除赠金**）达到 20 美元时立即执行 `cleanup.sh` 并停止。

---

## 1. 规格与安全设计

- **区域与可用区**：区域 `us-central1`，默认可用区 `us-central1-a`（可通过 `--zone` 或 `RDL_GCP_ZONE` 修改）。
- **机型**：`c3-standard-8`（8 vCPU、32 GiB 内存，Intel Sapphire Rapids），**按需实例（`--provisioning-model=STANDARD`），不使用 Spot**，与 `bench/profiles/cloud.toml` 的 8 核 / 28 GiB 容器限额对应。
- **启动盘**：100 GB `pd-balanced`（C3 不支持 `pd-standard`），启用 `--boot-disk-auto-delete`。
- **系统镜像**：动态解析官方镜像族 `ubuntu-os-cloud` / `ubuntu-2404-lts-amd64`（Ubuntu 24.04 LTS），不写死镜像版本名。
- **网络隔离**：每次运行新建独立 VPC（`rdl-<run-id>-net`）与子网（`rdl-<run-id>-subnet`），绝不使用自带 `0.0.0.0/0` 22 端口规则的 `default` 网络；仅放行 IAP 网段 `35.235.240.0/20` 访问 TCP 22 端口。虚拟机保留临时外部 IP 用于拉取 GitHub 代码与 Docker 镜像，不使用按小时额外收费的 Cloud NAT。
- **最小权限**：虚拟机不挂载任何服务账号（`--no-service-account --no-scopes`），不创建 Cloud Storage 桶，结果与失败日志全部通过 `gcloud compute scp --tunnel-through-iap` 取回。
- **硬性超时**：虚拟机创建时设置 `--max-run-duration=8h --instance-termination-action=DELETE`，到时间无论脚本是否还在运行，Google Cloud 都会直接删除虚拟机与启动盘。
- **glibc ABI 兼容构建**：Ubuntu 24.04 宿主机使用 glibc 2.39，而 `versions.lock` 中的 `rdl_runtime`（`debian:bookworm-slim`）使用 glibc 2.36。`startup.sh` 使用 `versions.lock` 中已固定 digest 的 `compactor_builder`（`rust:1-slim-bookworm`，glibc 2.36）构建 release 版 `rdl`，并在开跑前分别在宿主机和 `rdl_runtime` 容器内执行 `rdl --help` 验证兼容性。

---

## 2. 前置条件

### 2.1 安装并登录 `gcloud` CLI

1. 按官方文档安装 Google Cloud CLI：<https://cloud.google.com/sdk/docs/install>
2. 登录个人 Google 账号：
   ```bash
   gcloud auth login
   ```

### 2.2 创建专用项目并关联结算账号

建议使用单独项目承载本次基准，避免与个人其他资源混用：

```bash
export GCP_PROJECT_ID="rustdatalake-bench-<your-suffix>"
export GCP_BILLING_ACCOUNT_ID="<XXXXXX-XXXXXX-XXXXXX>" # 从控制台「结算」页面获取

gcloud projects create "${GCP_PROJECT_ID}" --name="rustdatalake-bench"
gcloud billing projects link "${GCP_PROJECT_ID}" --billing-account="${GCP_BILLING_ACCOUNT_ID}"
gcloud config set project "${GCP_PROJECT_ID}"
gcloud config set compute/region us-central1
gcloud config set compute/zone us-central1-a
```

### 2.3 启用必需 API

```bash
gcloud services enable \
  compute.googleapis.com \
  iap.googleapis.com \
  billingbudgets.googleapis.com \
  --project="${GCP_PROJECT_ID}"
```

若希望通过 `GCP_ALERT_EMAIL` 额外创建 Cloud Monitoring 邮件通知渠道，还需启用：

```bash
gcloud services enable monitoring.googleapis.com --project="${GCP_PROJECT_ID}"
```

### 2.4 检查 C3 CPU 配额

新项目的 `us-central1` 区域 `C3_CPUS` 默认配额可能小于 8，请先查询（只读命令）：

```bash
gcloud compute regions describe us-central1 \
  --project="${GCP_PROJECT_ID}" \
  --flatten="quotas[]" \
  --filter="quotas.metric=C3_CPUS" \
  --format="table(quotas.metric,quotas.limit,quotas.usage)"
```

`limit - usage` 必须 ≥ 8。若不足 8，需在 Google Cloud Console「IAM 和管理 → 配额与系统限制」中筛选 `C3 CPUs`（区域 `us-central1`）申请提额至至少 8。

### 2.5 查看赠金详情

进入 Google Cloud Console **结算 → 赠金（Billing → Credits）** 页面（<https://console.cloud.google.com/billing>），确认：

- 赠金余额（例如 Google 会员赠送的 10 美元赠金）；
- 赠金到期日期；
- 适用范围（确认涵盖 Compute Engine、Persistent Disk 与 VPC 外部 IP，且适用于本项目关联的结算账号）。

> 注意：即使存在赠金，本项目预算控制与闸门 G4 一律按**不扣除赠金的实际消耗（gross spend）**计算，上限 20 美元。

---

## 3. 预估费用

> **价格来源与查询日期：** 以下单价均查自 Google Cloud 官方定价页面，查询日期为 **2026-12-07**（区域：`us-central1`，爱荷华州）：
> - Compute Engine VM 实例定价（C3 系列）：<https://cloud.google.com/compute/vm-instance-pricing#c3_machine_types>
> - Compute Engine 磁盘与镜像定价（`pd-balanced`）：<https://cloud.google.com/compute/disks-image-pricing#disk>
> - VPC 网络定价（External IPv4 与出站流量）：<https://cloud.google.com/vpc/network-pricing#ipaddress>

### 3.1 单价明细（`us-central1`）

| 计费项 | 规格 | 官方单价 | 折合小时费率 |
| --- | --- | --- | ---: |
| 虚拟机计算 | `c3-standard-8`（8 vCPU / 32 GiB，按需） | `$0.403216 / 小时` | `$0.4032 / h` |
| 启动盘 | 100 GiB `pd-balanced`（区域单可用区） | `$0.10 / GiB·月`（`$10.00 / 月`，按 730 h 折算） | `$0.0137 / h` |
| 临时外部 IPv4 | 使用中的外部 IPv4（随 VM 自动释放） | `$0.005 / 小时` | `$0.0050 / h` |
| 入站流量（拉镜像/代码） | GitHub / Docker Hub / GHCR / Ubuntu apt | 免费 | `$0.0000 / h` |
| 出站流量（下载结果） | 通过 IAP 下载结果包（数 MB） | 极小（每次 `< $0.01`） | 忽略不计 |
| **合计小时费率** | | | **约 `$0.422 / h`** |

### 3.2 总费用估算（首次运行 + 复跑）

| 场景 | 预计总运行时长 | 估算毛费用（扣赠金前） | 10 美元赠金抵扣后净支出 |
| --- | --- | ---: | ---: |
| 单次正式运行（4 小时） | 4 h | 约 `$1.69` | `$0.00`（余约 `$8.31` 赠金） |
| 单次正式运行（8 小时，触达硬超时上限） | 8 h | 约 `$3.38` | `$0.00`（余约 `$6.62` 赠金） |
| **正式运行 + 一次复跑（4–8 h × 2）** | **8–16 h** | **约 `$3.38 – $6.75`** | **`$0.00`（10 美元赠金可全额覆盖）** |
| 含 1 次故障重跑的保守预算（8 h × 3） | 24 h | 约 `$10.13` | 约 `$0.13` |

- 正常完成“1 次正式运行 + 1 次复跑”毛费用预计在 **`$3.4 – $6.8`** 之间；即使计入额外 1 次排障重跑，总毛费用也在 **10 美元左右**，远低于 20 美元 G4 上限与 15 美元提醒阈值。
- 若 10 美元赠金适用于本项目结算账号且在有效期内，两次正式运行的毛费用预计可由赠金全额抵扣；超出赠金部分会从绑定的支付方式扣费，因此请务必先运行 `budget.sh` 建立预算告警。

---

## 4. 执行步骤

### 第 1 步：一次性创建预算告警

```bash
export GCP_BILLING_ACCOUNT_ID="<你的结算账号 ID>"
export GCP_PROJECT_ID="<你的项目 ID>"
# 可选：额外邮件提醒（默认结算账号管理员已会收到邮件）
# export GCP_ALERT_EMAIL="you@example.com"

# 先 dry-run 检查命令
deploy/gcp/budget.sh --dry-run

# 确认无误后执行（只需执行一次）
deploy/gcp/budget.sh
```

### 第 2 步：确保本地代码干净并已推送到 `origin`

虚拟机启动后会从 `origin` 克隆当前 `HEAD` commit：

```bash
git status
git push origin HEAD
```

### 第 3 步：先用 `--dry-run` 预览本次运行的全部 `gcloud` 命令

```bash
deploy/gcp/run.sh --dry-run
```

检查输出中的项目 ID、区域/可用区、`c3-standard-8`、`pd-balanced`、`--max-run-duration=8h` 以及清理命令是否符合预期。

### 第 4 步：执行首次正式云上基准

```bash
# 可在确认本月毛花费低于 15 美元后交互输入 yes，或显式传 RDL_GCP_SPEND_CONFIRMED=1
deploy/gcp/run.sh
```

- 脚本会先执行全部运行前检查（登录、API、`C3_CPUS` ≥ 8、无残留资源、月花费低于 15 美元确认）。
- 若你配置了结算数据导出到 BigQuery，可额外设置 `RDL_GCP_BILLING_BQ_TABLE="<project>.<dataset>.gcp_billing_export_v1_..."`，脚本会顺便查询本月毛花费并拦截 ≥ 15 美元的情况（但仍保留手动确认）。
- 运行期间脚本每隔 30 秒通过 guest attributes 打印一次进度（`install-docker` → `clone-repo` → `build-rdl` → `settle-load` → `run-bench` → `package-results` → `done`）。
- 完成后，结果自动下载并解压到 `results/cloud/<run-id>/`（含 `queries.csv`、`resources.csv`、`summary.csv`、`manifest.json`、`run-info.json` 与 `logs/`），随后自动删除全部云资源并复查确认无残留。

### 第 5 步：复跑检查可复现性

首次运行完成后，用 `--repeat` 在一台全新的 `c3-standard-8` 虚拟机上再跑一次：

```bash
deploy/gcp/run.sh --repeat
```

复跑结果会保存在 `results/cloud/<run-id>-repeat/`（`run-info.json` 中 `"repeat": true`），与首次结果并列存放。随后由开发者或 T17 比对两次运行各栈热轮中位数偏差是否 ≤ 15%。

---

## 5. 出问题时如何手动清理

`run.sh` 已注册 `EXIT` / `INT` / `TERM` `trap`，在脚本报错或按 `Ctrl-C` 时会自动删除虚拟机、防火墙规则、子网和 VPC 网络；同时虚拟机本身设置了 `--max-run-duration=8h --instance-termination-action=DELETE` 兜底。

如果本地终端意外断电、SSH/网络中断或需要立即止损（例如触发 G4 20 美元红线），请按以下步骤手动清理：

### 5.1 使用 `cleanup.sh` 兜底清理

```bash
# 1. 先预览将要删除的资源与命令（不修改任何云资源）
deploy/gcp/cleanup.sh --dry-run

# 2. 列出并交互确认后删除全部残留资源
deploy/gcp/cleanup.sh

# 如需跳过确认（例如脚本化紧急止损）：
# deploy/gcp/cleanup.sh --yes
```

`cleanup.sh` 会按严格依赖逆序删除：**VM → 磁盘 → 防火墙规则 → 子网 → VPC 网络**，并在完成后重新扫描验证无残留。

### 5.2 在 Google Cloud Console 核对无残留资源

运行 `cleanup.sh` 后，建议在控制台 (<https://console.cloud.google.com/>) 选中本项目逐项确认全部为空：

1. **Compute Engine → 虚拟机实例（VM instances）**：确认没有带标签 `project=rustdatalake` 或名称以 `rdl-` 开头的实例。
2. **Compute Engine → 磁盘（Disks）**：确认没有残留的 `rdl-*` 磁盘（孤立磁盘会持续按月计费）。
3. **VPC 网络 → IP 地址（IP addresses）**：确认没有任何保留的静态外部 IP（本项目不创建静态 IP，正常应为空）。
4. **VPC 网络 → 防火墙（Firewall）**：确认没有 `rdl-*-allow-iap-ssh` 规则。
5. **VPC 网络 → VPC 网络（VPC networks）**：确认没有 `rdl-*-net` 网络及 `rdl-*-subnet` 子网。
6. **结算 → 报告（Billing → Reports）**：确认累计毛费用（筛选“不含赠金”）未超过 20 美元，且后续不再新增 Compute Engine 费用。
