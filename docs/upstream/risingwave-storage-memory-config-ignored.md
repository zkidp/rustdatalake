# `risingwavelabs/risingwave`：存储缓存配置被整体静默忽略，且默认配置也打同一条警告

- **状态：** 草稿就绪（新 issue）。
- **来源任务：** T37 修订 3。调大缓存前，要先确认配置真的生效了。
- **查重（2026-12-13）：**
  - 在 issues 和 PR 中搜索 “should be set altogether”、“These configs will be ignored”、“block_cache_capacity_mb ignored”、“storage memory config ignored”，都没有相同的 issue。
  - 相关 PR：[#24644](https://github.com/risingwavelabs/risingwave/pull/24644)（调高存储内存上限比例，已合并）、[#19372](https://github.com/risingwavelabs/risingwave/pull/19372)（分开前端和 compactor 的总内存，已合并）。这两个 PR 都没有改动“忽略配置”的处理方式。
  - `main` 分支上 `src/compute/src/memory/config.rs` 的最后一次提交是 `c3f188eea`（2026-02-21），这段逻辑与 v3.1.2 相同。
- **复现：** 2026-12-13 在 8 vCPU 的 x86_64 机器（Ubuntu 26.04、Docker 29）上，用官方镜像 `risingwavelabs/risingwave:v3.1.2@sha256:7efe24b9…082d38` 复现，3 种情况的结果见下文。

---

## Title

Storage cache settings are silently dropped as a group (partial or over-budget config), and the default config logs the same "will be ignored" warning

## Summary

When `block_cache_capacity_mb`, `meta_cache_capacity_mb` and `shared_buffer_capacity_mb` are not all set, or when their sum plus the compactor memory exceeds 90% of the non-reserved memory, the compute node ignores **all three** settings and starts with the computed defaults. The only signal is one `WARN` line. A user who sets only `block_cache_capacity_mb = 512`, or sets a slightly too large combination, gets the default block cache (193 MiB in the reproduction below) and has no other way to find out.

The same warning is also logged when **none** of the three is set, which is the default configuration. Users therefore learn to ignore this line, and the cases where their settings really are dropped are easy to miss.

We hit this while tuning a streaming benchmark: we had to read the compute log to confirm whether our cache settings were in effect before we could interpret any cache experiment.

## Environment

- RisingWave v3.1.2, official image `risingwavelabs/risingwave:v3.1.2@sha256:7efe24b9006baf4b40cd9623557ebc1c344d3740b81f0b16dac7605aed082d38`
- Linux x86_64 (8 vCPU, Ubuntu 26.04), Docker 29, cgroup v2
- The same code is on `main` (`src/compute/src/memory/config.rs`, last changed in `c3f188eea`)

## Reproduction

```sh
mkdir -p /tmp/rwrepro && cd /tmp/rwrepro
: > a.toml                                                     # nothing set (default)
printf '[storage.cache]\nblock_cache_capacity_mb = 512\n' > b.toml   # only one of the three
printf '[storage]\nshared_buffer_capacity_mb = 1024\n[storage.cache]\nblock_cache_capacity_mb = 2048\nmeta_cache_capacity_mb = 512\n' > c.toml  # all three, over budget
IMG=risingwavelabs/risingwave:v3.1.2
for k in a b c; do
  docker run -d --name rw-$k --memory 4g -v /tmp/rwrepro:/cfg:ro $IMG \
    single_node --in-memory --config-path /cfg/$k.toml
done
sleep 40
for k in a b c; do echo "== $k"; docker logs rw-$k 2>&1 | grep -E 'will be ignored|block_cache_capacity:'; done
docker rm -f rw-a rw-b rw-c
```

## Actual behavior

| Case | Config | Log | Effective block cache |
|---|---|---|---|
| a | nothing set | `WARN ... (None, None, None) should be set altogether. These configs will be ignored.` | 193 MiB |
| b | `block_cache_capacity_mb = 512` only | `WARN ... (Some(512), None, None) should be set altogether. These configs will be ignored.` | 193 MiB |
| c | 2048 + 512 + 1024 MiB | `WARN ... = 3.71 GiB exceeds allowed storage_memory_bytes 1.89 GiB. These configs will be ignored.` | 193 MiB |

In all three cases the compute node starts normally, and the memory outline shows `block_cache_capacity: 193.00 MiB`.

## Expected behavior

- **Case a (default):** no warning; nothing was configured, so there is nothing to ignore.
- **Case b (partial):** either use the value the user did set and derive the other two from the remaining budget, or fail at startup with an error that names the missing keys. Neither should depend on noticing one `WARN` line.
- **Case c (over budget):** fail at startup with a clear error (preferred, because the user asked for a specific size), or scale the three values down proportionally and log the effective values at `WARN`. Today all three are replaced by defaults that may be much smaller than any of the requested values.
- **In all cases:** make the effective cache sizes visible after startup, for example in the memory outline next to the requested values, or through a metric or system table, so that operators can check them without reading startup logs.

## Suspected cause

[`src/compute/src/memory/config.rs` (v3.1.2), `storage_memory_config`](https://github.com/risingwavelabs/risingwave/blob/v3.1.2/src/compute/src/memory/config.rs#L142-L190):

- the `match` accepts only `(Some, Some, Some)` whose sum stays within `STORAGE_MEMORY_MAX_PROPORTION` (0.9) of the non-reserved memory;
- any other combination, including `(None, None, None)`, falls into the `c =>` arm, which logs `should be set altogether. These configs will be ignored.` and returns `(None, None, None)`;
- the over-budget branch also returns `(None, None, None)`.

The comment above the `match` documents this as intended ("Other invalid combinations ... will be ignored"), so this is a usability request rather than a logic bug.

## Suggested fix

A minimal first step, which only changes behavior that has no effect today:

```rust
// in the fallback arm
(None, None, None) => (None, None, None), // default config: nothing to warn about
c => {
    tracing::warn!(/* existing message */);
    (None, None, None)
}
```

Beyond that, we suggest discussing:

1. failing fast on over-budget or partial cache settings, behind a flag if backward compatibility matters;
2. reporting both the requested and the effective cache sizes in the memory outline.

We can turn the minimal change into a PR if that direction is acceptable.
