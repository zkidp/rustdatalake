# T23 RustFS 分配器回收延迟对范围读的影响

- **里程碑：** M6（上游贡献）
- **前置任务：** T20（测量程序 `it_objstore_perf_ab` 与基线数据）
- **范围：** `crates/rdl-cli/tests/it_objstore_perf.rs`（只新增 A/B 单元格和采集项）、`docs/reports/T23.md`、`docs/upstream/rustfs-range-get-kernel-cpu-ttfb.md`（末尾追加一节跟进评论草稿）。
- **性质：** 纯测量。不改动任何产品代码、`deploy/compose.yaml`、`bench/` 下的配置和 `versions.lock`。

## 背景

T20 发现：RustFS 1.0.7 处理 1–4 MiB 的页缓存命中范围读时，内核态 CPU 是 MinIO 的 2.4–3.25 倍，首字节延迟约 2.3 倍；而且 RustFS 的匿名内存始终停在约 26 MiB，MinIO 会涨到约 254 MiB。云上正式结果中，R 栈因此比 M 栈慢 1.22–1.38 倍。已提交上游 issue [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059)。

开发者审查 RustFS 源码（`main` `ea5949e3b`，与 1.0.7 相同）后，提出一个更具体的推测：

1. `rustfs/src/main.rs` 在启动时执行 `MiMalloc::option_set_default(mi_option_purge_delay, 0)`，Linux 版还以 `no_thp` 特性编译 mimalloc（关闭透明大页）。两者都来自 [rustfs/rustfs#9211](https://github.com/rustfs/rustfs/pull/9211)（2026-11-06），目的是降低常驻内存，PR 说明中写明未评估吞吐。
2. 本地范围读会把整个请求范围拷进一块新分配的缓冲区（`crates/ecstore/src/io_support/bitrot.rs` 调用 `pread_bytes`，`mmap_copy` 路径为 `Bytes::copy_from_slice`，`direct_read_copy` 路径为 `vec![0; length]`）。
3. `purge_delay = 0` 时，请求结束释放的缓冲区立即归还内核；下一个请求重新分配时，内核要逐页处理缺页并清零。这能同时解释三个现象：内核态 CPU 随范围大小上升、匿名内存不增长、T20 中换用 `direct_read_copy` 几乎无效。
4. RustFS 自己的文档 `docs/operations/nixl-s3-over-rdma.md` 已记录同一机制对写入的影响（`MIMALLOC_PURGE_DELAY=-1` 让写入吞吐从约 14 GB/s 提高到约 18 GB/s），但没有关于读路径的数据。

`docs/operations/multipart-memory.md` 说明，可以在启动前设置环境变量 `MIMALLOC_PURGE_DELAY`（单位毫秒）覆盖这个默认值。因此可以直接用已锁定的 1.0.7 镜像做 A/B，不需要重新编译。**这只是推测，需要用数据证实或排除。**

## 第 1 步：确认环境变量生效

在正式测量前，用同一个 1.0.7 镜像各启动一次容器，分别设置 `MIMALLOC_PURGE_DELAY=1000` 和 `MIMALLOC_VERBOSE=1`（或其他能打印 mimalloc 选项的方式）。从启动日志或 `/proc` 中确认 `purge_delay` 的实际取值，并对照不设置时的取值。确认不了就按停止规则处理，不要继续测量。

## 第 2 步：A/B 测量

在 `it_objstore_perf_ab` 中新增以下单元格。数据、查询、限额和 T20 完全相同：SF1，8 条查询，每条 1 轮冷 + 3 轮热，外加 `4 MiB × 30` 范围读扫描。

| 单元格 | CPU | RustFS 额外环境变量 |
| --- | ---: | --- |
| `R_baseline_0.75` | 0.75 | 无（等同 `purge_delay=0`） |
| `R_purge_10_0.75` | 0.75 | `MIMALLOC_PURGE_DELAY=10` |
| `R_purge_100_0.75` | 0.75 | `MIMALLOC_PURGE_DELAY=100` |
| `R_purge_1000_0.75` | 0.75 | `MIMALLOC_PURGE_DELAY=1000` |
| `R_purge_never_0.75` | 0.75 | `MIMALLOC_PURGE_DELAY=-1` |
| `R_purge_never_drc_0.75` | 0.75 | `MIMALLOC_PURGE_DELAY=-1`，`RUSTFS_OBJECT_MMAP_READ_METHOD=direct_read_copy` |
| `M_baseline_0.75` | 0.75 | （MinIO，无） |
| `R_fresh_2.00` | 2.00 | 无，容器新启动 |
| `R_fresh_purge_never_2.00` | 2.00 | `MIMALLOC_PURGE_DELAY=-1`，容器新启动 |
| `M_fresh_2.00` | 2.00 | （MinIO，新启动） |

- `R_baseline_0.75` 和 `R_purge_never_0.75` 各再跑 1 次，用两次的差值估计噪声，写进报告。
- 每个单元格都用新容器，避免上一个单元格的内存状态影响下一个。

除 T20 已有的指标（8 条查询热执行合计、对象存储 CPU 的 user/sys、节流、GET 范围读首字节延迟 p50、`4 MiB × 30` 的耗时和 sys CPU）外，新增采集：

- **缺页次数：** 对象存储进程 `/proc/<pid>/stat` 中的 `minflt`，在 8 条查询前后、`4 MiB × 30` 扫描前后各读一次，报告差值和每请求平均值。
- **内存代价：** 对象存储容器 cgroup `memory.stat` 的 `anon`，以及进程 `/proc/<pid>/status` 的 `RssAnon`。记录写入后、热查询结束时，以及热查询结束后空闲 60 秒时三个时刻的值。上游改 `purge_delay=0` 就是为了降内存，所以内存代价和性能收益同样重要。

## 第 3 步：结论与上游材料

报告回答以下问题，每条附数据：

1. 推测是否成立：`purge_delay` 调大后，RustFS 的内核态 CPU、缺页次数、首字节延迟是否明显下降，与 MinIO 的差距还剩多少。
2. 哪个取值收益和内存代价最平衡：给出每个取值的性能收益和多占用的匿名内存。
3. 去掉分配器因素后，剩余差距中 `mmap_copy` 与 `direct_read_copy` 的差别有多大，即剩余部分是否来自整段 mmap 拷贝。
4. 对上游修复方案的建议，在下面两种中选择或组合，并说明理由：
   - **A. 读缓冲池化：** 读路径从现有的 `BytesPool`（`crates/io-core/src/pool.rs`）取缓冲区，用完归还，其余内存仍立即回收；
   - **B. 调整默认值：** 把 `purge_delay` 默认值改为一个小的非零值。

然后在 `docs/upstream/rustfs-range-get-kernel-cpu-ttfb.md` 末尾追加一节“跟进评论草稿（#10059）”：英文，只写数据和结论，附最小复现（单盘 RustFS 1.0.7，设置与不设置 `MIMALLOC_PURGE_DELAY`，`4 MiB` 范围读），不超过一屏。

## 测量规则

- 在 `rdl-dev` 的 Docker 排他锁内执行，锁内最后一步清理。遵守 `AGENTS.md` 中 `rdl-dev` 的规则：编译前检查磁盘剩余空间，编译时设置 `CARGO_PROFILE_DEV_DEBUG=0`；单次占锁时长写进报告。
- 测量程序保持 `#[ignore]`，用 `--release` 运行，结果表格贴进报告。
- 辅助工具只能用 Rust 写在测试代码里，不要新增其他语言的脚本。

## 验收

| 验收项 | 命令或方法 | 通过条件 |
| --- | --- | --- |
| 环境变量生效 | 第 1 步 | 报告中给出 `purge_delay` 实际取值的证据 |
| A/B 数据完整 | 第 2 步 | 10 个单元格 + 2 次重复全部有数据，全部查询 `MATCH` |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 改动范围 | `git diff --stat main` | 只改动本卡“范围”中列出的文件 |

## 停止规则

- 第 1 步无法确认环境变量生效：停止，汇报观察到的现象。
- 不许修改 `deploy/compose.yaml`、`bench/profiles/*.toml`、`versions.lock`。即使 `MIMALLOC_PURGE_DELAY` 效果显著，也不加进本项目默认配置，是否采用由开发者决定。
- 不许给 R 栈比 M 栈更多的 CPU 或内存。
- 不许从源码编译 RustFS 或修改 RustFS 代码；本卡只测已锁定的 1.0.7 镜像。
- 推测不成立（各取值下内核态 CPU 下降不到 20%）：照常交付数据和报告，在结论中写明不成立，并列出数据指向的其他方向。
- 不要在任何公开渠道发帖或评论；跟进评论只写草稿，由开发者本人发布。

## 交付

- PR：分支 `task/T23-rustfs-purge-delay`。
- 报告：`docs/reports/T23.md`，按 `docs/tasks/_REPORT_TEMPLATE.md` 编写，包含第 1 步证据、第 2 步全部表格、第 3 步四个问题的结论。
