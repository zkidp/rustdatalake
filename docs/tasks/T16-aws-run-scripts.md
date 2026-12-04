# T16 AWS 云上基准脚本（闸门 G4）

- **里程碑：** M6
- **前置任务：** T14；脚本要等 G3 通过后才能执行
- **执行者：** 代理编写脚本；**开发者本人用自己的 AWS 凭据执行**。代理不得创建任何云资源。
- **范围：** `deploy/aws/`（允许使用 shell 脚本和 AWS CLI）、`deploy/aws/README.md`。

## 目标

开发者用一条命令在 AWS 上完成一轮正式基准：开实例、跑测试、取回结果、销毁实例。费用控制在 20 美元以内。

## 规格（已定）

- 区域 us-east-1，机型 m7i.2xlarge（8 vCPU、32 GB，x86_64），**按需实例，不用 Spot**。
- 系统盘为 gp3 100 GB。AMI 用 Ubuntu 24.04 LTS 官方镜像，通过 SSM 参数查询，不要写死 AMI ID。
- 每次运行都新开实例，跑完立即终止。

## 要求

1. **`deploy/aws/budget.sh`**：只需执行一次，创建 AWS Budgets 预算。月预算 20 美元，在实际花费达到 15 美元时发邮件告警。邮箱从环境变量读取，不要写进脚本或仓库。
2. **`deploy/aws/run.sh`**：
   - 先做检查：AWS CLI 已登录、区域正确、本月已花费金额（通过 Cost Explorer 查询）低于 15 美元，否则拒绝运行。
   - 创建临时安全组（只开放 SSM，不开放 22 端口）和带 SSM 权限的实例角色，给所有资源打上标签 `project=rustdatalake`、`run-id=<时间戳>`。
   - 用 user-data 安装 Docker 和 Rust，拉取当前 git commit 的代码，构建后执行 `rdl bench all --profile cloud`，再把结果打包上传到一个临时 S3 桶，或者通过 SSM 取回。
   - **硬性超时**：实例开机后 6 小时无论结果如何都自动关机，实例的 shutdown 行为设为 terminate。
   - 结束时下载结果到 `results/cloud/<run-id>/`，然后删除实例、安全组、角色和临时桶。
   - 用 `trap` 保证脚本中途退出时也会执行清理。
3. **`deploy/aws/cleanup.sh`**：按 `project=rustdatalake` 标签找出并删除所有残留资源，供兜底使用。
4. **`deploy/aws/README.md`**：
   - 前置条件；
   - 预估费用：m7i.2xlarge 按需约 0.40 美元/小时，以 AWS 官网当前价格为准。单次 4 到 8 小时，约 2 到 4 美元；加上第二台实例复跑，总计预计 10 美元以内；
   - 执行步骤；
   - 出问题时如何手动清理。
5. 复跑：用 `run.sh --repeat` 在一台新实例上再跑一次，用于检查结果的可复现性（中位数偏差不超过 15%）。

## 验收（代理侧）

- 用 `shellcheck` 检查所有脚本，不能有警告。
- 提供 `run.sh --dry-run`：只打印将要调用的 AWS CLI 命令，不实际执行。把 dry-run 的输出贴进报告。
- README 中的费用估算标明了数据来源和日期。

## 停止规则

- 任何需要真实执行 AWS 命令才能验证的部分，都交给开发者执行，代理不要执行。
- G4：累计费用达到 20 美元时，开发者立即运行 `cleanup.sh` 并停止。
