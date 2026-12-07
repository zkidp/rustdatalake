# T24 RustFS 空闲内存回落与缺页定位

- **里程碑：** M6（上游贡献）
- **前置任务：** T23（`it_objstore_perf_ab` 的 `t23` 套件、`minflt` 与内存采集）
- **范围：** `crates/rdl-cli/tests/it_objstore_perf.rs`（只新增 `t24` 套件、采集项和解析辅助函数）、`docs/reports/T24.md`。
- **性质：** 纯测量。不改动任何产品代码、`deploy/compose.yaml`、`bench/` 下的配置和 `versions.lock`。

## 背景

T23 证实：RustFS 1.0.7 启动时把 mimalloc 的 `purge_delay` 设为 0（来自 [rustfs/rustfs#9211](https://github.com/rustfs/rustfs/pull/9211)），这是范围读内核态 CPU 偏高、每个 `4 MiB` 请求约 4,700 次缺页的主因。设为 `100–1000 ms` 后，内核态 CPU 下降约 64%，缺页下降 98% 以上。跟进评论已发到 [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059)。

准备向上游提修复前，还缺两项数据：

1. **空闲后内存能否回落。** #9211 设为 0 的唯一目的是降低常驻内存。T23 只观察了 60 秒空闲：`10 ms` 在 20–40 秒内回到基线，`100` 和 `1000 ms` 都没有回落。RustFS 自带空闲回收循环（`rustfs/src/allocator_reclaim.rs`）：默认开启，每 30 秒采样一次，连续 3 次空闲后调用 `MiMalloc::collect(true)`，约需 90 秒，超出了 T23 的观察窗口。如果 `100–1000 ms` 在约 90 秒后能回到基线，改默认值（方案 B）就有充分理由：空闲内存不变，性能明显提升。**这只是推测，需要数据证实。**
2. **缺页发生在哪里。** 每个 `4 MiB` 请求约 4,700 次缺页，约 18 MiB，是响应体的约 4.5 倍，说明不只是 `pread_bytes` 分配的那一块缓冲。读缓冲池化（方案 A）要改哪些位置，取决于缺页在各阶段的分布。RustFS 自带 GET 阶段统计：`crates/ecstore/src/disk/local.rs` 中的 `read_mmap_page_fault_counts` 会分别记录 mmap 映射和拷贝阶段的缺页增量；环境变量 `RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED`、`RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE`、`RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_INTERVAL_SECS`、`RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_FILE` 可以把阶段汇总写到本地文件，默认路径为 `/var/log/rustfs/get-stage-summary.log`。以上依据的是上游 `main` 的源码，**1.0.7 镜像是否支持、输出了哪些字段，需要先确认。**

## 第 1 步：确认阶段汇总可用

用已锁定的 1.0.7 镜像启动一个容器，设置 `RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED=true`、`RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE=1`，并把汇总间隔设短一些（例如 5 秒）。写入一个对象，做几次 `4 MiB` 范围读，然后用 `docker cp` 取出汇总文件。

在报告中记录：

- 文件是否生成；
- 有哪些阶段名和字段；
- 是否包含缺页相关字段（mmap 映射、mmap 拷贝、`direct_read_copy` 各阶段的缺页增量）。

镜像不支持这些环境变量，或输出中没有缺页字段时：第 3 步改为停止规则中的替代做法，第 2 步照常进行。

## 第 2 步：空闲内存时间线

在 `it_objstore_perf_ab` 中新增 `RDL_AB_SUITE=t24` 套件。数据和限额与 T23 相同：SF1，0.75 核。每个单元格都用新容器。流程如下：

1. 写入 SF1 数据后，空闲 180 秒，每 10 秒采样一次内存（**写入后时间线**）。
2. 跑 8 条查询，1 轮冷 + 3 轮热，与 T23 相同。然后再空闲 180 秒，每 10 秒采样一次（**读取后时间线**）。
3. 每个采样点记录：cgroup `memory.stat` 的 `anon`、进程 `/proc/<pid>/status` 的 `RssAnon`、`/proc/<pid>/stat` 的累计 `minflt`。

单元格：

| 单元格 | RustFS 额外环境变量 |
| --- | --- |
| `R_purge_0` | 无（等同 `purge_delay=0`） |
| `R_purge_10` | `MIMALLOC_PURGE_DELAY=10` |
| `R_purge_100` | `MIMALLOC_PURGE_DELAY=100` |
| `R_purge_1000` | `MIMALLOC_PURGE_DELAY=1000` |
| `R_purge_1000_noreclaim` | `MIMALLOC_PURGE_DELAY=1000`，`RUSTFS_ALLOCATOR_RECLAIM_ENABLED=false` |
| `R_purge_0_noreclaim` | `RUSTFS_ALLOCATOR_RECLAIM_ENABLED=false` |
| `M_baseline` | （MinIO，无） |

- `R_purge_100` 和 `R_purge_1000` 各再跑 1 次，用来估计噪声。
- 两个 `noreclaim` 单元格用来确认：回落是不是由 RustFS 的空闲回收触发的。
- 第 2 步只看内存，不比较性能；8 条查询仍要求全部 `MATCH`。

报告中为每个单元格给出两条时间线（表格即可，不需要画图），并标出：

- 回落时刻，即 `anon` 回到 `R_purge_0` 同一时刻的值加 5 MiB 以内的最早采样点；
- 180 秒末的 `anon`。

## 第 3 步：缺页按阶段分布

只跑 `4 MiB × 30` 单流范围读，与 T23 第 3 部分相同，数据和对象也相同。三个单元格都开启阶段汇总，采样率为 1：

| 单元格 | RustFS 额外环境变量（另加阶段汇总相关变量） |
| --- | --- |
| `R_stage_mmap_copy` | 无 |
| `R_stage_direct_read_copy` | `RUSTFS_OBJECT_MMAP_READ_METHOD=direct_read_copy` |
| `R_stage_purge_never` | `MIMALLOC_PURGE_DELAY=-1` |

对每个单元格：

- 用 `/proc/<pid>/stat` 得到 30 次请求的总缺页数；
- 从阶段汇总中取出各阶段的缺页数和耗时；
- 算出“读取拷贝阶段的缺页”占总缺页的比例，其余部分记为“读取拷贝以外”。

报告要回答：`pread_bytes` 那块缓冲约占总缺页的多少？剩下的部分，阶段汇总能否指出发生在哪些阶段？指不出来时如实写明，并列出源码中读路径上其余会整段分配的位置供开发者判断，例如 bitrot 校验、`tokio::io::duplex`、HTTP 响应体。只读源码，不做推断性结论。

阶段汇总会增加开销，这三个单元格的耗时不与 T23 比较。

## 第 4 步：结论

报告回答以下问题，每条附数据：

1. `100` 和 `1000 ms` 在空闲多久后回到基线？回落是否依赖 RustFS 的空闲回收（对照 `noreclaim` 单元格）？
2. 写入后与读取后两条时间线是否一致？
3. 如果只改默认值（方案 B），推荐哪个值？理由要同时覆盖 T23 的性能数据和本卡的内存数据。
4. 每个 `4 MiB` 请求约 4,700 次缺页，各阶段各占多少？方案 A 至少要改哪几个位置？

## 测量规则

- 在 `rdl-dev` 的 Docker 排他锁内执行，锁内最后一步清理。遵守 `AGENTS.md` 中 `rdl-dev` 的规则：编译前检查磁盘剩余空间，编译时设置 `CARGO_PROFILE_DEV_DEBUG=0`。预计占锁 60–80 分钟，实际时长写进报告。
- 测量程序保持 `#[ignore]`，用 `--release` 运行，结果表格贴进报告。
- 辅助工具只能用 Rust 写在测试代码里，不要新增其他语言的脚本。

## 验收

| 验收项 | 命令或方法 | 通过条件 |
| --- | --- | --- |
| 阶段汇总可用性 | 第 1 步 | 报告给出汇总文件的实际内容（节选即可）或不可用的证据 |
| 时间线完整 | 第 2 步 | 7 个单元格加 2 次重复，两条时间线全部有数据；查询全部 `MATCH` |
| 缺页分布 | 第 3 步 | 3 个单元格都有总缺页数；有阶段数据时给出占比 |
| 格式与静态检查 | `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、`cargo test --workspace` | 全部通过 |
| 改动范围 | `git diff --stat main` | 只改动本卡“范围”中列出的文件 |

## 停止规则

- 1.0.7 镜像不支持阶段汇总，或输出中没有缺页字段：不要改用其他工具（`perf`、`bpftrace` 等都需要 root，`rdl-dev` 上没有权限），第 3 步只报告三个单元格的总缺页数，并在报告中写明阶段数据不可得。
- 不许修改 `deploy/compose.yaml`、`bench/profiles/*.toml`、`versions.lock`。
- 不许从源码编译 RustFS 或修改 RustFS 代码；本卡只测已锁定的 1.0.7 镜像。
- 不许给 R 栈比 M 栈更多的 CPU 或内存。
- 不要在任何公开渠道发帖或评论。

## 交付

- PR：分支 `task/T24-rustfs-idle-reclaim`。
- 报告：`docs/reports/T24.md`，按 `docs/tasks/_REPORT_TEMPLATE.md` 编写，包含第 1 步证据、第 2 步时间线、第 3 步缺页分布、第 4 步四个问题的结论。
