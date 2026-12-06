# T15 本机阶段试跑（闸门 G3）

- **里程碑：** M5
- **前置任务：** T14、T18、T19（基准只依赖这三项；T12 属于产品线，不阻塞本机试跑）
- **执行者：** 开发者本人在自己机器上运行；代理负责准备命令和分析结果。
- **范围：** `results/local/`（原始数据不提交，只提交 summary 和分析）、`docs/reports/T15.md`。

## 目标

在开发者本机上用 SF1 跑完 R、J、M 三套栈，确认流程、正确性和采样都没有问题，作为是否开云实例的闸门。

## 步骤（开发者执行）

在开发服务器 `rdl-dev` 上运行。它是 Linux 加 cgroup v2，采样准确，详见 AGENTS.md。

```sh
ssh rdl-dev
tmux new -s t15                      # 全程约 1.5–2 小时，断开 SSH 不影响
cd ~/work/rustdatalake
git fetch && git switch main && git pull --ff-only
cargo build --release -p rdl-cli     # worker 容器挂载的就是这个二进制
flock /tmp/rdl-docker.lock -c './target/release/rdl bench all --profile local; docker ps -aq --filter name=rdl-bench- | xargs -r docker rm -f'
```

- 必须在 Docker 排他锁内运行，和代理的集成测试排队，不要绕过。
- 用 `./target/release/rdl`，不要用 debug 构建。
- `rdl-dev` 上开发者自己的常驻容器（与本项目无关）可以保留，但要在报告里记下它们运行前后的 CPU 和内存占用。

`rdl-dev` 只有 4 核、15 GB 内存，所以 local profile 的资源限额默认设为 4 核、12 GB（见 T14）。

## 代理的工作

1. 运行前检查：`rdl-dev` 上可用内存至少 13 GB，磁盘剩余空间至少 25 GB，没有本项目的其他容器在运行（锁空闲）。把这些写成检查清单交给开发者。
2. 运行后分析 `summary.csv` 和 `queries.csv`：
   - 是否有 FAIL 或 MISMATCH；
   - 同一查询 5 轮热查询之间的离散度（最大值除以最小值），超过 1.5 的标出来；
   - 采样是否有缺口（相邻两次采样间隔超过 3 秒）。
3. 写出 G3 结论。

## G3 通过条件

- 三套栈都没有 FAIL 和 MISMATCH；
- 所有输出文件齐全；
- 离散度异常的查询不超过 3 条，或者能解释原因。

## 不通过时

不开云实例。代理按问题分类，提出修复任务（新的任务卡草稿），交给开发者派发。

## 注意

本机结果只用于内部检查，**不对外发布**，也不要写进 README。
