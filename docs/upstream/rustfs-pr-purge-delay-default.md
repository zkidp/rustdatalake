# RustFS PR 草稿：Linux 上 mimalloc `purge_delay` 默认值改为 1000 ms

- **分支：** `zkidp/rustfs` 的 `fix/mimalloc-purge-delay-default`（基于上游 `main` `e92abff3b`）
- **改动：** `rustfs/src/main.rs` 把 `option_set_default(mi_option_purge_delay, 0)` 改为 `1000`，补注释；同步更新 `docs/operations/multipart-memory.md`。
- **依据：** T23（性能）、T24（空闲内存）。
- **状态：** 不再提交。维护者已在 2026-12-07 自行提交 [rustfs/rustfs#10124](https://github.com/rustfs/rustfs/pull/10124)（删除覆盖、回到 mimalloc 默认 1000 ms，已获批准），与本草稿方向相同。本草稿和 `zkidp/rustfs` 的 `fix/mimalloc-purge-delay-default` 分支仅作记录。剩余首字节延迟由 [rustfs/rustfs#10126](https://github.com/rustfs/rustfs/pull/10126)（单盘范围读流式直出）和 rustfs/backlog#3487 跟进。

标题：

```
perf(runtime): default mimalloc purge delay to 1000 ms on Linux
```

正文：

````markdown
## Related Issues

Refs #10059

## Summary of Changes

On Linux, `rustfs/src/main.rs` sets mimalloc's `purge_delay` to `0` at startup (#9211). With a 0 ms delay, every large per-request buffer is returned to the kernel when it is freed, and the next request faults in and zeroes fresh pages. On warm, page-cache-hit range-GETs this costs about 4,700 minor faults per `4 MiB` request and makes kernel CPU the largest part of RustFS's CPU time (details in #10059).

This PR changes the default to `1000` ms, which is also mimalloc's own built-in default. Free arena ranges are kept for 1 s, so the next request reuses them without new faults. The existing idle allocator reclaim loop (`rustfs/src/allocator_reclaim.rs`, enabled by default) still returns the retained memory once the process goes quiet. `MIMALLOC_PURGE_DELAY` set before startup still overrides the default. The `no_thp` build setting is unchanged. `docs/operations/multipart-memory.md` is updated to describe the new default and the trade-off of `0` and `-1`.

## Verification

Measured on the released `rustfs/rustfs:1.0.7` image (`sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`), single disk, 4-core Intel N100, Ubuntu 22.04, cgroup v2, 0.75 CPU limit, fresh container per cell, 100% page-cache hits. The patched value was applied with `MIMALLOC_PURGE_DELAY=1000` at startup, which sets the same allocator option this PR changes. With `MIMALLOC_VERBOSE=1`, the variable shows `option 'purge_delay': 1000`; without it, mimalloc prints its built-in `1000` and `main()` then overrides it to `0` (exit stats show the same purge counts as an explicit `MIMALLOC_PURGE_DELAY=0`).

Performance (8 TPC-H SF1 queries, 736 range-GETs per warm pass, plus 30 sequential `4 MiB` range-GETs):

| Metric | Current default (`0`) | `1000` ms |
| --- | ---: | ---: |
| 8-query warm sum | 7,975 ms | 5,433 ms |
| RustFS system CPU (8 queries) | 3,304 ms | 1,207 ms |
| Range-GET TTFB p50 | 8.11 ms | 4.67 ms |
| `4 MiB × 30` wall time | 730 ms | 311 ms |
| Minor faults per `4 MiB` GET | 4,667 | 67 |

Idle memory (cgroup `anon`, sampled every 10 s for 180 s after the warm queries; `1000` ms run twice):

| Cell | Right after queries | +180 s idle |
| --- | ---: | ---: |
| Current default (`0`) | 27.2 MiB | 25.0 MiB |
| `1000` ms | 57.8 / 46.2 MiB | 27.2 / 27.5 MiB |
| `1000` ms, `RUSTFS_ALLOCATOR_RECLAIM_ENABLED=false` | 61.6 MiB | 61.6 MiB |

With `1000` ms, memory returned to within 2.5 MiB of the current default 60–90 s after traffic stopped, in line with the reclaim loop's 30 s × 3 idle ticks. With reclaim disabled it did not return at all, so the reclaim loop is what restores idle RSS.

Patched build: this commit was built with `cargo build --release --locked --bin rustfs` (Rust 1.100.1, Ubuntu 22.04) and run directly on the host (single disk, no CPU limit), once with no allocator variables (new default) and once with `MIMALLOC_PURGE_DELAY=0` (previous default). Each run seeds a 128 MiB object, warms it, then reads it as 30 sequential `4 MiB` range-GETs; two runs per setting:

| Setting | Minor faults per `4 MiB` GET | System CPU (30 GETs) | Wall time (30 GETs) | `RssAnon` right after | `RssAnon` +150 s idle |
| --- | ---: | ---: | ---: | ---: | ---: |
| New default | 0 / 1 | 150 / 150 ms | 530 / 667 ms | 52.7 / 53.8 MiB | 38.0 / 38.7 MiB |
| `MIMALLOC_PURGE_DELAY=0` | 4,106 / 4,105 | 590 / 620 ms | 1,077 / 1,076 ms | 34.7 / 34.7 MiB | 34.9 / 34.6 MiB |

The new default drops in one step 60 s after the reads stop and stays 3–4 MiB above the previous default at the end of the window. The wall time includes the Python client's per-request signing overhead.

Checks run on this commit: the release build above, `git diff --check`, `rustfmt --check rustfs/src/main.rs`, `scripts/check_doc_paths.sh`, `scripts/check_no_planning_docs.sh`. The build reports one existing `unused_mut` warning in `rustfs/src/pool_reload.rs`, unrelated to this change.

Not run: package Clippy (the change only edits an integer literal and a comment), and a multi-node soak like the one in rustfs/backlog#2872, which I cannot access.

## Impact

Linux binaries only. Under traffic, resident memory is higher by the free ranges mimalloc retains (about +20–35 MiB in the single-node runs above). It returns to the previous level after the process has been idle long enough for allocator reclaim; deployments with continuous traffic or `RUSTFS_ALLOCATOR_RECLAIM_ENABLED=false` keep the retained ranges. Operators who prefer the previous behavior can set `MIMALLOC_PURGE_DELAY=0`. Rollback is a revert of this commit.

## Additional Notes

`100` ms performed about the same as `1000` ms with twice the faults; `10` ms returned memory sooner but was 58% slower on the `4 MiB` sweep. Reusing per-request read buffers (for example through `BytesPool`) would remove the faults independent of allocator settings; this PR does not attempt that.
````
