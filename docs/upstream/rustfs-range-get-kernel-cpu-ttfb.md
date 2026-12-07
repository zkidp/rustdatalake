# 上游问题 #4：RustFS 在页缓存命中的 1–4 MiB 范围读上内核态 CPU 为 MinIO 的 2.4–3.25 倍、TTFB 约 2.3 倍

> **开发者说明**
> - **上游仓库：** `rustfs/rustfs`
> - **提交入口：** 新建 issue：[https://github.com/rustfs/rustfs/issues/new](https://github.com/rustfs/rustfs/issues/new)
> - **查重结论：** **草稿就绪（截至 2026-12-07 无相同开放 issue；`1.0.7` 为最新正式发布版本，`main` `2c533701` 仍保留默认 `MmapCopy` 与 `tokio::io::duplex` 路径）**。
>   - 已检查开放的官方基准报告 [#9413](https://github.com/rustfs/rustfs/issues/9413)（8 盘纠删码、`warp` 4 KiB / 1 MiB 整对象读取、并发 `c=16`），该报告场景与本问题（单盘、100% OS 页缓存命中、1–4 MiB Parquet 行组 `Range-GET`）不同，正文已专门说明差异。
>   - 已检查已关闭的旧性能 issue（#2154、#73、#2573、#8015）及 `1.0.7` 之后合入 `main` 的相关 PR（#9715、#9868），均未解决单盘 1–4 MiB Range-GET 的高内核态 CPU 与高 TTFB 问题。
> - **建议提交的形式：** 新 issue（标签建议：`performance`, `ecstore`）。
> - **开发者注意事项：** 草稿同时给出了 `0.75 CPU` 和新鲜启动 `2.00 CPU`（零 CPU 节流）两组完整数据，并删除了所有内部环境标识；机器仅标注硬件规格（4-core Intel N100, Ubuntu 22.04）。

---

## Title

`perf(get): 2.4x–3.25x higher kernel CPU and ~2.3x higher TTFB than MinIO on page-cached 1–4 MiB S3 range-GETs (single-disk)`

## Issue Body

### Summary

When serving repeated HTTP/1.1 range-GET requests (1–4 MiB Parquet row-group reads, 100% OS page-cache hits) from a single-disk container, RustFS `1.0.7` uses **less user-space CPU** than MinIO (`RELEASE.2026-11-23T00-10-37Z`), yet spends **2.4x–3.25x more kernel (`system_usec`) CPU**, resulting in **~2.3x higher TTFB** and **35%–92% lower range-GET throughput** under identical cgroup limits — even with zero CPU throttling.

Note on [#9413](https://github.com/rustfs/rustfs/issues/9413): The official benchmark in #9413 reported RustFS outperforming MinIO on reads (`warp GET 4KiB` 1.90x, `warp GET 1MiB` 1.20x) on an 8-drive erasure-coded cluster at `c=16` with full-object reads. Our workload differs in three specific ways that expose a single-disk range-GET bottleneck: (1) single local disk, (2) 100% OS page-cache hit (`io.stat rbytes = 0`), and (3) repeated analytical **1–4 MiB byte-range GETs** (`HTTP 206`) over persistent HTTP/1.1 keep-alive connections (Parquet row-group reads via DataFusion / OpenDAL). Notably, for small ranges (`4 KiB` / `64 KiB`), our measurements agree with #9413 — RustFS uses slightly *less* CPU per request than MinIO — and the regression scales sharply with range byte length from `256 KiB` up to `4 MiB`.

### Environment

- **RustFS version:** `1.0.7` — latest published release as of 2026-12-07 (`rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`, commit [`03c8a173`](https://github.com/rustfs/rustfs/commit/03c8a1733d57a6ffc3095f63f765d396f5d04a3a)). Verified empirically on `1.0.7`; source inspection at `main` commit [`2c533701`](https://github.com/rustfs/rustfs/commit/2c533701937fd77f7bd9dc505af03e1523620dca) (2026-12-06) confirms `MmapCopy` default and `tokio::io::duplex` are still present on `main`.
- **Comparison baseline:** MinIO `RELEASE.2026-11-23T00-10-37Z` (single-disk mode, `/data`).
- **Host:** Linux x86_64 (4-core Intel N100, Ubuntu 22.04, cgroup v2, Docker 29).
- **Container limits (identical for both):** Tested at both **`0.75 CPU / 2 GiB`** and **fresh-started `2.00 CPU / 2 GiB`** (fresh container start to avoid RustFS's startup `OnceLock` caching `cpu_cores = 1` from `0.75 CPU`).
- **Dataset:** Identical byte-for-byte TPC-H SF1 Parquet files (largest: `133,341,077 B`, 34 row groups; second: `48,633,505 B`, 13 row groups), 100% resident in OS page cache (`cgroup io.stat rbytes = 0` during warm reads).

### Minimal Reproduction

1. Start single-disk RustFS `1.0.7` and MinIO containers with identical `--cpus 2.0 --memory 2g` and default environment variables (single `/data` volume).
2. Upload a ~133 MiB binary file (`test.parquet`) into bucket `lake`.
3. Warm the OS page cache once by reading the file through the S3 endpoint.
4. Issue 30 sequential `4 MiB` range-GET requests (`Range: bytes=<offset>-<offset+4194303>`) over a persistent HTTP/1.1 keep-alive connection (confirming `HTTP/1.1 206` + `Content-Length`, 100% connection reuse), recording container cgroup v2 `cpu.stat` (`usage_usec`, `user_usec`, `system_usec`, `nr_throttled`, `throttled_usec`), `memory.stat` (`anon`, `file`), and `io.stat` (`rbytes`) before and after.
5. Repeat with concurrency `1`, `2`, `4` over a 736-request range-GET trace (~`798.5 MiB` total, average range ~`1.08 MiB`, max ~`4 MiB`), and compare against `4 KiB` / `64 KiB` ranges.

### Expected Behavior

Local single-disk range-GETs on page-cached files should reuse pooled read/stream buffers (avoiding per-request `mmap`/`munmap` and repeated multi-MiB kernel zero-page faults) and stream without materializing the full range before sending the first byte, bringing kernel CPU and TTFB in line with MinIO (or better, given RustFS's lower user-space CPU).

### Actual Behavior

1. **Both `0.75 CPU` and zero-throttling `2.00 CPU` show the same 2.4x–3.25x kernel CPU gap and ~2.3x TTFB gap** — ruling out CPU quota starvation as the root cause (throttling at `0.75 CPU` only amplifies the underlying gap).
2. **User-space CPU (`user_usec`) is actually 8%–20% *lower* on RustFS than MinIO**, while **kernel CPU (`system_usec`) is 2.4x–3.25x *higher*** (`58%` of RustFS total CPU is spent in the kernel vs `32%–33%` for MinIO).
3. **Anonymous RSS (`memory.stat anon`) stays completely flat on RustFS (`26.4 -> 26.7 MiB`)** during multi-hundred-MiB warm query bursts, whereas MinIO grows `anon` (`70.2 -> 254.4 MiB`) to reuse warm heap/pool buffers without returning multi-MiB allocations to the OS on every request.

### Empirical Evidence

#### 1. Analytical 8-query TPC-H SF1 workload (`0.75 CPU` vs fresh-started `2.00 CPU`, 786 identical HTTP/1.1 keep-alive requests = 736 Parquet `GET-Range` + 50 metadata `GET-Full`, `798.66 MiB`, 4 TCP connections, 100% keep-alive reuse, `io.stat rbytes = 0`)

| Group | CPU Limit | 8q Warm Sum (ms) | R/M Ratio | Obj Store CPU (ms) | User / Sys CPU (ms) | Sys Share | Throttled (ms) | GET-Range TTFB p50 (ms) | GET-Range Total p50 (ms) |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `RustFS @ 0.75` | 0.75 CPU | 8,270.2 | **1.43x** | 5,770.1 | 2,423.8 / **3,372.7** | **58.5%** | 2,774.3 | **7.83** | 9.32 |
| `MinIO @ 0.75` | 0.75 CPU | 5,787.3 | 1.00x | 3,765.9 | 2,530.8 / **1,201.9** | **31.9%** | 1,877.1 | **3.42** | 5.67 |
| `RustFS @ 2.00` (fresh) | 2.00 CPU | 5,087.2 | **1.17x** | 4,504.2 | 1,993.0 / **2,620.7** | **58.2%** | **0.0** | **5.96** | 6.95 |
| `MinIO @ 2.00` (fresh) | 2.00 CPU | 4,358.9 | 1.00x | 3,250.2 | 2,163.2 / **1,074.9** | **33.1%** | **0.0** | **2.56** | 4.58 |

At fresh-started `2.00 CPU` with **0.0 ms throttling** (`nr_throttled = 0` for both), RustFS spends **2.44x** more kernel CPU (`2,620.7 ms` vs `1,074.9 ms`) and has **2.33x** higher median `GET-Range` TTFB (`5.96 ms` vs `2.56 ms`), while spending **7.9% less** user CPU (`1,993.0 ms` vs `2,163.2 ms`).

#### 2. Isolated S3 micro-benchmark (no DataFusion): replaying the exact 736 range-GETs (`798.51 MiB`) at `2.00 CPU` (zero throttling)

| Concurrency | RustFS Wall (ms) | MinIO Wall (ms) | R/M Wall | RustFS MiB/s | MinIO MiB/s | RustFS CPU (User / Sys ms) | MinIO CPU (User / Sys ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 1 | **3,981.5** | 2,953.2 | **1.35x** | 200.6 | 270.4 | 3,605.7 (1,568 / **2,038**) | 3,425.2 (2,275 / **1,150**) |
| 2 | **2,824.5** | 1,587.9 | **1.78x** | 282.7 | 502.9 | 3,509.6 (1,415 / **2,095**) | 2,529.5 (1,769 / **760**) |
| 4 | **2,695.0** | 1,405.6 | **1.92x** | 296.3 | 568.1 | 3,710.9 (1,379 / **2,332**) | 2,482.9 (1,589 / **894**) |

#### 3. Range-size sweep on a `133.3 MiB` page-cached Parquet file (`2.00 CPU`, concurrency 1)

| Range Size | Reqs | RustFS Wall (ms) | MinIO Wall (ms) | R/M | RustFS p50 (ms) | MinIO p50 (ms) | RustFS User / Sys (ms) | MinIO User / Sys (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `4 KiB` | 100 | 268.5 | 219.3 | 1.22x | 2.18 | 2.21 | 141.8 / 89.5 | 187.5 / 68.3 |
| `64 KiB` | 100 | 249.6 | 213.6 | 1.17x | 2.18 | 1.74 | 105.8 / 99.3 | 229.0 / 49.2 |
| `256 KiB` | 100 | 338.4 | 244.8 | 1.38x | 3.04 | 2.15 | 174.5 / 145.3 | 249.9 / 49.8 |
| `1 MiB` | 80 | 422.3 | 341.5 | 1.24x | 4.95 | 4.24 | 152.8 / **222.7** | 281.7 / **130.6** |
| `4 MiB` | 30 | 430.9 | 274.8 | **1.57x** | **14.18** | **8.71** | 130.6 / **266.9** | 134.8 / **157.2** |
| `4 MiB` (fresh `2.00 CPU`) | 30 | **498.4** | **238.9** | **2.09x** | — | — | `sys` **359.2 ms** (`rchar=150.6 MiB`, `syscr=66`, `syscw=498`) | `sys` **110.6 ms** (**3.25x** ratio) |

For `4 KiB` and `64 KiB`, RustFS total CPU per request (`2.05–2.31 ms/req`) is actually slightly *lower* than MinIO (`2.56–2.78 ms/req`). The kernel CPU regression scales specifically with range size (`256 KiB` → `4 MiB`).

#### 4. Single-variable RustFS config A/B matrix (`0.75 CPU`, 8 analytical queries + `4 MiB x 30` sweep)

| Knob Tested | 8q Warm Sum (ms) | User / Sys CPU (ms) | GET TTFB p50 (ms) | `4 MiB x 30` Wall / Sys (ms) |
| --- | ---: | --- | ---: | --- |
| Default (`mmap_copy`) | 8,270.2 | 2,423.8 / 3,372.7 | 7.83 | 544.5 / 278.3 |
| `RUSTFS_OBJECT_MMAP_READ_METHOD=direct_read_copy` | 8,015.1 (-3.1%) | 2,458.5 / 3,179.3 | 7.20 | 535.6 / 248.2 |
| `RUSTFS_OBJECT_MMAP_READ_ENABLE=false` | 7,677.9 (-7.2%) | 2,574.5 / 2,796.1 (-17.1% sys) | 7.00 | **705.2 / 351.1** (+29.5% regression) |
| `RUSTFS_BUFFER_PROFILE=DataAnalytics` | 8,322.5 (+0.6%) | 2,464.7 / 3,405.4 | 8.14 | 615.0 / 307.8 |
| `RUSTFS_CONSOLE_ENABLE=false` | 8,102.2 (-2.0%) | 2,269.1 / 3,359.9 | 8.21 | 648.7 / 330.5 |
| `RUSTFS_GET_CODEC_STREAMING_ROLLOUT=on` + `MULTIPART_ENABLE=true` | 8,059.1 (-2.5%) | 2,316.4 / 3,385.1 | 8.14 | **884.9 / 399.0** (+62.5% regression) |
| `RUSTFS_OBJECT_GET_SKIP_BITROT_VERIFY=true` *(diagnostic only)* | 7,706.5 (-6.8%) | 2,039.7 / 3,211.7 | 7.46 | 724.9 / 340.7 |

Disabling `mmap_copy` removes ~17% of kernel CPU on the 8-query mix (confirming `mmap`/`munmap` overhead is a real contributor), yet kernel CPU still remains **2.33x** MinIO's and `4 MiB` reads regress `+29.5%`. Bitrot verification accounts for only `~384 ms` of user CPU and leaves kernel CPU unchanged.

#### 5. Full TPC-H (22 queries) on a cloud VM: the gap grows with data volume

Same two stacks (identical query engine, catalog and Parquet files; only the object store differs), run on a Google Cloud `c3-standard-8` VM (8 vCPU, 32 GiB, `pd-balanced` disk). The object store container is limited to `1.25 CPU / 4 GiB` in both stacks. 1 cold round + 5 warm rounds per scale factor; all 132 query results per stack match the reference answers.

| Scale factor | RustFS warm-round median (s) | MinIO warm-round median (s) | RustFS / MinIO | Whole-stack CPU seconds, RustFS / MinIO |
| ---: | ---: | ---: | ---: | ---: |
| SF1 | 6.06 | 4.59 | **1.32x** | 131.5 / 116.7 (+13%) |
| SF10 | 68.65 | 50.23 | **1.37x** | 1466.8 / 1298.9 (+13%) |

Warm rounds are very stable (SF1 RustFS: 6.05–6.12 s across 5 rounds), so the gap is not noise. On the 4-core N100 host above, the same 8-query comparison showed 1.17x–1.43x depending on the CPU limit; on the cloud VM the gap is 1.32x at SF1 and widens to 1.37x at SF10, where more bytes are served through the range-GET path.

### Suspected Root Cause (Pinned Source Links)

1. **Full-range materialization + per-request `mmap`/`munmap` (`MmapCopy` default):**
   - `1.0.7`: [`crates/ecstore/src/disk/local.rs#L1725-L1747`](https://github.com/rustfs/rustfs/blob/03c8a1733d57a6ffc3095f63f765d396f5d04a3a/crates/ecstore/src/disk/local.rs#L1725-L1747), [`#L2277-L2281`](https://github.com/rustfs/rustfs/blob/03c8a1733d57a6ffc3095f63f765d396f5d04a3a/crates/ecstore/src/disk/local.rs#L2277-L2281), [`#L5204-L5262`](https://github.com/rustfs/rustfs/blob/03c8a1733d57a6ffc3095f63f765d396f5d04a3a/crates/ecstore/src/disk/local.rs#L5204-L5262)
   - `main` (`2c533701`): [`crates/ecstore/src/disk/local.rs#L2805`](https://github.com/rustfs/rustfs/blob/2c533701937fd77f7bd9dc505af03e1523620dca/crates/ecstore/src/disk/local.rs#L2805), [`#L6095`](https://github.com/rustfs/rustfs/blob/2c533701937fd77f7bd9dc505af03e1523620dca/crates/ecstore/src/disk/local.rs#L6095)
   - For local shard reads up to `32 MiB`, `MmapCopy` performs `mmap` → allocate `Bytes` → `copy_from_slice` (minor page faults) → `munmap` (`mmap_lock` + TLB shootdown) across the entire range before the first HTTP byte is written, inflating both TTFB and kernel CPU.
2. **Unpooled multi-MiB per-request buffer allocations + immediate OS reclamation:**
   - Even with `direct_read_copy` or `MMAP_READ_ENABLE=false`, RustFS's `anon` RSS stays flat at `26.4 → 26.7 MiB` while serving `798.5 MiB` of 1–4 MiB range-GETs. Each multi-MiB buffer and `tokio::io::duplex` allocation appears to hit the allocator's `mmap`/`munmap` or `madvise(MADV_DONTNEED)` threshold immediately upon drop, causing repeated kernel zero-page faults and TLB invalidations on every range-GET (unlike MinIO's warm pooled buffers).
3. **`tokio::io::duplex` copy chain on local GET reads:**
   - `1.0.7`: [`crates/ecstore/src/set_disk/read.rs#L2983-L2984`](https://github.com/rustfs/rustfs/blob/03c8a1733d57a6ffc3095f63f765d396f5d04a3a/crates/ecstore/src/set_disk/read.rs#L2983-L2984)
   - `main` (`2c533701`): [`crates/ecstore/src/set_disk/read.rs#L4014-L4015`](https://github.com/rustfs/rustfs/blob/2c533701937fd77f7bd9dc505af03e1523620dca/crates/ecstore/src/set_disk/read.rs#L4014-L4015)
   - Local single-disk GETs allocate a bounded `tokio::io::duplex` pipe (up to several MiB) and copy bytes across an extra spawned task before handing them to the HTTP response writer.

### Suggested Fix

1. Reuse a bounded pool of read/stream buffers (e.g., `1–4 MiB` reusable chunks) for local range-GETs so warm analytical reads do not trigger per-request `mmap`/`munmap` and kernel zero-page faults.
2. For single-disk (`EC:0` / non-parity) local range-GETs, stream verified 1 MiB bitrot blocks directly from `pread` into the HTTP response body without materializing the full range via `MmapCopy` or bouncing through an extra `tokio::io::duplex` copy, reducing both TTFB and `system_usec`.

---

## 跟进评论草稿（#10059）

> 供开发者审阅后自行发布至 [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059)（代理未发布）。
> 末尾的最小复现已在 `rdl-dev` 的 Docker 锁内实跑验证（2026-12-08，默认与 `MIMALLOC_PURGE_DELAY=1000` 各 2 轮，结果与 T23 一致）。原先基于 aws CLI 的版本因桶名 `b` 不合法（S3 要求至少 3 个字符）无法运行；rdl-dev 自带的 curl 7.81 的 `--aws-sigv4` 签名会被 RustFS 拒绝（`SignatureDoesNotMatch`），所以改用 Python 标准库签名。

````markdown
Follow-up A/B confirms that `mi_option_purge_delay = 0` (introduced in #9211) is the primary root cause of the 2.4x–3.25x kernel CPU gap above.

Tested on the same `rustfs/rustfs:1.0.7` image (`sha256:69bd3c4d...`), 4-core Intel N100, Ubuntu 22.04, cgroup v2, 100% page-cache hits (`io.stat rbytes = 0`), fresh container per cell (8 TPC-H SF1 queries = 736 range-GETs + `4 MiB × 30` single-stream range-GETs):

| Config (CPU limit) | 8q Warm Sum | Obj CPU (User / Sys) | GET TTFB p50 | 8q Warm1 `minflt` (/range) | `4 MiB × 30` Wall / Sys | `4 MiB` `minflt` (/req) | `anon` Warm / Idle+60s |
| --- | ---: | --- | ---: | --- | --- | --- | --- |
| Default `purge_delay=0` (0.75) | 7,975 ms | 5,592 (2,278 / **3,304**) | 8.11 ms | 905,321 (1,230) | 730 / **399 ms** | 140,009 (**4,667**) | 27.0 / 24.8 MiB |
| `MIMALLOC_PURGE_DELAY=10` (0.75) | 5,441 ms | 3,219 (2,111 / **1,187**) | 4.80 ms | 17,796 (24.2) | 492 / 137 ms | 3,842 (128) | 49.9 / **27.8 MiB** |
| `MIMALLOC_PURGE_DELAY=100` (0.75) | 5,689 ms | 3,435 (2,287 / **1,192**) | 4.82 ms | 19,147 (26.0) | 324 / **99 ms** | 3,697 (123) | 51.8 / 52.3 MiB |
| `MIMALLOC_PURGE_DELAY=1000` (0.75) | **5,433 ms** | 3,235 (2,059 / **1,207**) | 4.67 ms | 6,701 (9.1) | **311** / 139 ms | 1,997 (67) | **47.0 / 45.5 MiB** |
| `MIMALLOC_PURGE_DELAY=-1` (0.75) | 5,380 ms | 3,264 (2,054 / **1,191**) | 4.66 ms | 2 (0.0) | 330 / **94 ms** | 1 (0.0) | 98.5 / 96.0 MiB |
| `MIMALLOC_PURGE_DELAY=-1` + `direct_read_copy` (0.75) | 5,543 ms | 3,373 (2,262 / 1,233) | 4.73 ms | 441 (0.6) | 312 / 105 ms | 964 (32) | 69.5 / 69.5 MiB |
| MinIO baseline (0.75) | 6,259 ms | 4,216 (2,981 / 1,250) | 2.98 ms | 7,029 (9.6) | 639 / 221 ms | 0 (0.0) | 267.3 / 267.3 MiB |
| Default `purge_delay=0` (2.00, 0 throttle) | 5,044 ms | 4,449 (1,875 / **2,645**) | 5.78 ms | 911,783 (1,239) | 464 / **322 ms** | 145,034 (**4,835**) | 29.6 / 27.7 MiB |
| `MIMALLOC_PURGE_DELAY=-1` (2.00, 0 throttle) | **4,503 ms** | **3,217** (2,016 / **1,153**) | 4.12 ms | 236 (0.3) | **270 / 114 ms** | 0 (0.0) | 116.6 / 116.6 MiB |
| MinIO baseline (2.00, 0 throttle) | 4,320 ms | 3,289 (2,115 / 1,119) | 2.66 ms | 3,476 (4.7) | 238 / 138 ms | 1 (0.0) | 253.4 / 253.4 MiB |

Key takeaways:
1. With `purge_delay=0`, each `4 MiB` range-GET triggers ~4,700 minor page faults (~18 MiB of freshly zeroed pages, ~4.5x the response size). Setting `MIMALLOC_PURGE_DELAY` to `100`–`1000` ms removes 98%–99% of those faults and 56%–65% of kernel CPU. RustFS total CPU then ends up slightly *below* MinIO at both 0.75 and 2.00 CPU, at a cost of `+20–25 MiB` `anon` RSS (still ~5x lower than MinIO's 253–267 MiB).
2. `100` and `1000` ms are indistinguishable in this test. Neither returned memory to the OS within a 60 s idle window (`10` ms did, within 20–40 s, but was 52% slower than `100` ms on the `4 MiB` sweep). I did not measure past 60 s, so whether `allocator_reclaim` (~90 s idle by default) brings RSS back down is not verified yet.
3. With `purge_delay=-1`, `mmap_copy` and `direct_read_copy` perform the same (within noise). A `+1.46 ms` TTFB p50 gap vs MinIO remains at 2.00 CPU (4.12 vs 2.66 ms), while Total p50 is close (5.02 vs 4.71 ms). My guess is that this comes from materializing and verifying the full range before the first byte is sent, but I have not profiled it.
4. Suggestion: stop forcing `purge_delay` to `0` in `rustfs/src/main.rs`. The simplest change is to drop the override and fall back to mimalloc's own default (`1000` ms), or pick a value in `100`–`1000` ms. Longer term, pooling GET buffers (e.g. `BytesPool`) would remove the per-request allocation regardless of allocator settings.

Minimal repro (single-disk `rustfs/rustfs:1.0.7`, Linux host; only `docker`, `python3` and `awk` needed). Each case seeds a 128 MiB object, warms it once, then reads it as 30 sequential `4 MiB` range-GETs while sampling `/proc/<pid>/stat`:

```sh
IMG=rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c
run_case() {
  name=$1; shift
  docker run -d --name rfs --cpus 2.0 --memory 2g -p 127.0.0.1:9000:9000 \
    -e RUSTFS_ACCESS_KEY=testkey -e RUSTFS_SECRET_KEY=testsecret -e RUSTFS_VOLUMES=/data "$@" "$IMG" >/dev/null
  until curl -fsS http://127.0.0.1:9000/health/ready >/dev/null 2>&1; do sleep 1; done
  python3 s3probe.py seed; python3 s3probe.py get
  PID=$(docker inspect --format '{{.State.Pid}}' rfs)
  read -r mf0 st0 < <(awk '{print $10, $15}' /proc/$PID/stat)
  python3 s3probe.py get
  read -r mf1 st1 < <(awk '{print $10, $15}' /proc/$PID/stat)
  echo "$name minflt/req=$(( (mf1-mf0)/30 )) stime_ticks=$((st1-st0))"
  docker rm -f rfs >/dev/null
}
run_case default
run_case purge_delay_1000 -e MIMALLOC_PURGE_DELAY=1000
```

Output (2 runs each, 4-core N100):

```
default            minflt/req=4362  stime_ticks=29 / 26
purge_delay_1000   minflt/req=0     stime_ticks=13 / 15
```

<details><summary><code>s3probe.py</code> (stdlib-only SigV4 client, ~35 lines)</summary>

```python
# Minimal SigV4 S3 client (stdlib only) for the T23 #10059 repro validation.
import datetime, hashlib, hmac, http.client, os, sys
HOST, AK, SK, REGION = "127.0.0.1:9000", "testkey", "testsecret", "us-east-1"
conn = http.client.HTTPConnection(HOST, timeout=120)
def req(method, path, body=None, headers=None):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    h = {"host": HOST, "x-amz-date": amz, "x-amz-content-sha256": "UNSIGNED-PAYLOAD"}
    h.update(headers or {})
    names = sorted(h)
    creq = "\n".join([method, path, "", "".join(f"{k}:{h[k]}\n" for k in names), ";".join(names), "UNSIGNED-PAYLOAD"])
    scope = f"{day}/{REGION}/s3/aws4_request"
    sts = "\n".join(["AWS4-HMAC-SHA256", amz, scope, hashlib.sha256(creq.encode()).hexdigest()])
    k = ("AWS4" + SK).encode()
    for part in (day, REGION, "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    h["Authorization"] = f"AWS4-HMAC-SHA256 Credential={AK}/{scope}, SignedHeaders={';'.join(names)}, Signature={sig}"
    conn.request(method, path, body=body, headers=h)
    r = conn.getresponse(); data = r.read()
    if r.status >= 300:
        sys.exit(f"{method} {path} -> {r.status} {data[:300]!r}")
    return data
cmd = sys.argv[1]
if cmd == "seed":
    req("PUT", "/repro")
    req("PUT", "/repro/obj", body=os.urandom(128 << 20))
elif cmd == "get":
    for i in range(30):
        s = i * 4194304
        assert len(req("GET", "/repro/obj", headers={"range": f"bytes={s}-{s + 4194303}"})) == 4194304
```

</details>
````
