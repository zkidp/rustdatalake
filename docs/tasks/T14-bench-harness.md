# T14 基准框架 `rdl bench`

- **里程碑：** M5
- **前置任务：** T08、T13
- **范围：** `crates/rdl-bench`、`crates/rdl-cli` 中的 `bench` 子命令、`bench/profiles/{local,cloud}.toml`，以及第 9 条所需的 `crates/rdl-init` 健康检查改动。

## 目标

`rdl bench <r|j|m|all> --profile local|cloud` 按 DESIGN.md 的"基准"一节自动完成整轮测试，输出原始 CSV 和运行清单（manifest）。

## 要求

1. **profile 文件**：内容包括规模列表（local 为 `[1]`，cloud 为 `[1, 10]`）、热查询轮数（5）、每条查询的超时（600 秒）、cgroup 限额（CPU 核数、内存），以及随机种子。local profile 的限额默认 4 核、12 GB，以适配开发服务器 `rdl-dev`；cloud profile 的限额默认 8 核、28 GB。
2. **执行流程**（对每个规模、每套栈）：
   1. 用 `docker compose down -v` 清场；
   2. 记录开始时间，然后执行 `compose up`；
   3. 等到第一条探针查询（`select 1`，并读取一张表的元数据）成功，计为**冷启动时间**；
   4. 灌数。灌数时间单独记录，不计入冷启动时间；
   5. 静置 5 分钟，采集**空闲内存**；
   6. 跑 1 轮冷查询，再跑 5 轮热查询，每条查询都用 T08 的模块比对结果；
   7. 查询期间每 1 秒采样一次所有容器的内存和 CPU，用于计算**峰值内存**和**CPU 秒**；
   8. 采集**镜像总体积**。
3. **随机化**：栈的运行顺序和每轮内的查询顺序都用固定种子打乱，种子写入 manifest。
4. **资源限额**：用 compose 的 `deploy.resources.limits` 或 `cpus`/`mem_limit`，三套栈的总限额相同。每套栈内部如何在服务之间分配，要写在 manifest 里。
5. **采样方式**：Linux 上直接读 cgroup v2 的 `memory.current` 和 `cpu.stat`。Windows 和 Docker Desktop 读不到 cgroup，退回用 `docker stats --no-stream --format json`，并在 manifest 中标注 `sampler=docker-stats`。正式结果只采用 cgroup 采样。
6. **输出**：放在 `results/<profile>/<timestamp>/` 下，包括：
   - `queries.csv`：stack, config, scale, round, query, status, plan_ms, exec_ms, wall_ms；
   - `resources.csv`：stack, scale, phase, ts, container, mem_bytes, cpu_usec；
   - `summary.csv`：每套栈每个规模一行，含各项指标的中位数、最小值、最大值；
   - `manifest.json`：机器信息（CPU 型号、核数、内存、OS、内核、Docker 版本）、所有镜像 digest、git commit、种子和 profile。
7. **失败处理**：FAIL 和 MISMATCH 都照实记录，不重试，也不替换成别的查询；整轮跑完后在终端打印汇总表。
8. **J 栈计时口径（T13 遗留）**：T13 的手动验证是每条查询单独启动一次 `spark-sql`，测出的时间包含 JVM 启动，和 DataFusion 比不公平。T14 要做到：
   - 在同一个 Spark 会话里依次执行一轮的全部查询，每条查询单独计时（例如用一个长驻的 `spark-sql` 进程或 Spark Thrift Server，由 Rust 驱动），`exec_ms` 只包含查询本身；
   - Spark 会话的启动时间单独记录（例如 `queries.csv` 中一行 `query=session_start`），并计入冷启动时间；
   - 在 manifest 中写明 J 栈用的是哪种方式。
9. **M 栈初始化（T13 遗留）**：`rdl-init` 目前只认 RustFS 的健康检查路径 `/health/ready`，而 MinIO 是 `/minio/health/ready`。T14 让 M 栈也能走 `rdl init`（例如在 `rdl-init` 中按配置选择健康检查路径），不再依赖 `bench/stacks/README.md` 里的手工 curl 步骤。
10. **镜像引用**：三套栈的镜像一律从 `versions.lock` 读取并带 digest；MinIO 用 `ghcr.io/zkidp/minio` 的转存副本。

## 验收

- 在本机执行 `rdl bench r --profile local` 完整跑完，各输出文件齐全。
- 单元测试覆盖三项：采样解析（cgroup 和 docker stats 两种格式）、随机顺序可复现（同一种子得到相同顺序）、summary 的计算。
- 用同一种子跑两次，执行顺序完全一致。

## 停止规则

- 某套栈无法在指定的资源限额内启动：如实记为 FAIL，不要为它单独放宽限额。报告里注明，由开发者决定是否调整全局限额。
