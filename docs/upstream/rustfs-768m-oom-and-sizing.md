# `rustfs/rustfs`: Continuous RisingWave + Iceberg S3 workload hits 768 MiB container OOM (`1.0.7`); standalone S3 `mc` stress did not OOM — `#9145` follow-up & assistance request

- **Status:** Draft ready (do **not** publish automatically — recommended as a follow-up comment on open [rustfs/rustfs#9145](https://github.com/rustfs/rustfs/issues/9145) requesting maintainer guidance on isolating anonymous memory growth, rather than opening a duplicate OOM issue).
- **Component & Version:** `rustfs/rustfs:1.0.7` (`sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`, latest release as of 2026-12-12)
- **Deduplication (checked 2026-12-12):**
  - **Open:** [rustfs/rustfs#9145](https://github.com/rustfs/rustfs/issues/9145) (*"Single drive 1.0.4: anonymous memory accumulates across list / PUT / DeleteObjects and is never released, OOM at 1.5 GiB after two rounds"*).
    - **Maintainer comments (`houseme`, all on `2026-11-04`):** Targeted `1.0.4` and then-current `main` (`#9112`, `#9171`), noting that cgroup `anon` numbers alone do not distinguish live allocations from allocator retention and asking the original reporter to re-test on a `main` build containing `#9112` (not specifically soliciting `1.0.7` traces).
    - **Contributor comparison (`rhaslund`, `2026-12-04`):** Compared `1.0.4` vs `1.0.6` / `main` and noted that re-running the original sequence on `1.0.6`, `1.0.7`, or `main` with per-step `anon` readings would help confirm.
    - **THP / mimalloc arena comment (`naturalflavo`, `2026-12-09`):** Reported on `rustfs/rustfs:1.0.0` (2 GiB Kubernetes pod) that anonymous memory grew ~25 MiB/h and **never dropped even at night with little traffic** (`RssAnon: 845,052 kB`, `AnonHugePages: 817,152 kB` = 97% of `anon`; cgroup `anon = 825 MiB`, `anon_thp = 798 MiB`), tracing this to mimalloc 3.5.1 defaulting to `allow_thp = 2` + `purge_delay = 1000 ms` before `#9211`, while an A/B comparison showed `1.0.7` defaults had `AnonHugePages = 0` (`172 / 0 MiB` → `406 / 0 MiB` over ~9 min).
  - **Closed / already present in `1.0.7`:** `#9211` (disables Linux THP and sets `MIMALLOC_PURGE_DELAY=0` in `1.0.5+`), `#6539` (`DEFAULT_ALLOCATOR_RECLAIM_ENABLED = true` verified at `crates/config/src/constants/runtime.rs:106` in tag `1.0.7`), and `#9086` (`Trino Iceberg write burst`).
  - **Relevant docs in `1.0.7`:** [`docs/operations/multipart-memory.md`](https://github.com/rustfs/rustfs/blob/1.0.7/docs/operations/multipart-memory.md) notes: *"The reclaim loop waits for request, delete-tail, scanner, heal, EC and GET-buffer activity to become idle. Continuous traffic can skip reclaim."*
- **Environment:** Single-node, single-drive Docker container (`RUSTFS_VOLUMES=/data`, `RUSTFS_CONSOLE_ENABLE=false`), x86_64 Ubuntu 26.04, 8 vCPU host (AMD EPYC 7B13, 4 physical cores × 2 threads, 2 physical cores pinned to the storage/engine stack via `--cpuset-cpus`), Docker 29, cgroup v2 (`memory.max` = `768m` / `1152m` / `1536m`, no swap).

---

## Summary & Scope of Reproduction

Under a `768 MiB` container memory limit (`rustfs/rustfs:1.0.7`), `rustfs` **was OOM-killed (`ExitCode = 137`, `OOMKilled = true`) only under the full-stack concurrent streaming workload** (RisingWave v3.1.2 Hummock state-store checkpoints + range GETs + Lakekeeper/rdl-compactor Iceberg writes). An **independent standalone S3 stress test** (`8` consecutive rounds of `mc mirror` + `ls -r` + GET + `rm --recursive --force`) under the exact same `768 MiB` limit **did not reproduce the OOM** (`oom_kill = 0`, `ExitCode = 0`, container remained `running`): memory pressure in the standalone run stayed mostly in reclaimable kernel page cache (`file` up to `596.8 MiB`) while `anon` remained bounded at **`187.2 MiB` (~190 MiB)**.

Therefore, we **cannot** yet provide a standalone S3-only reproducer without RisingWave, and we explicitly request upstream assistance to help instrument and isolate what request pattern or concurrent path drives `anon` from ~190 MiB (standalone `mc`) to `454–815 MiB` (full-stack RisingWave + Iceberg).

---

## Cgroup v2 Evidence: Formal Runs, Revision 2/3, and OOM Kill Timelines

### 1. Page Cache (`file`) vs Process Anonymous Memory (`anon`)

Across all sampled RisingWave + RustFS runs (`10 s` cgroup v2 sampling):
- **Page cache (`file`) was actively reclaimed:** When approaching the `768 MiB` limit, Linux cgroup v2 consistently reclaimed `file` downward (e.g. `L0 W2 2000`: `494.4 MiB -> 146.5 MiB` while `memory.events.max` climbed to `582,873`; `L2 W2 2000`: `490.7 MiB -> 204.8 MiB` before termination).
- **`anon` grew continuously during active load:** Under `checkpoint_frequency = 4` (`250 ms` barrier) at `768 MiB`, `anon` reached `454–596 MiB`; under `checkpoint_frequency = 1` (`250 ms` barrier) with higher limits (`1152 MiB` / `1536 MiB`), `anon` peaked at **`699.5–815.4 MiB`** (zero OOM).
- **How this differs from the `2026-12-09` THP / mimalloc-arena data point (`naturalflavo`) on `#9145`:** `naturalflavo` investigated `rustfs/rustfs:1.0.0`, where THP-backed mimalloc arenas (`AnonHugePages` = 97% of `RssAnon`) prevented pages from being purged so `anon` never dropped during low-traffic/idle periods. Our tests run on **`rustfs/rustfs:1.0.7`**, which already has `#9211` (`no_thp` / `MIMALLOC_PURGE_DELAY=0` enabled by default). Correspondingly, **`anon` in our `1.0.7` runs DID partially drop back once load stopped**: during the 300 s post-load settle phase (`t = 950 -> 1250 s`), `anon` fell from `727.9 MiB` to **`480.7 MiB`** (`1536 MiB` limit) and from `735.0 MiB` (`815.4 MiB` peak) to **`469.4 MiB`** (`1152 MiB` limit). Even with THP disabled and partial post-load release to `~470 MiB`, active `anon` reached `454–815 MiB` under continuous RisingWave + Iceberg load and was OOM-killed under a `768 MiB` container limit, consistent with `docs/operations/multipart-memory.md` (*"Continuous traffic can skip reclaim"*).

### 2. Formal Runs Summary (`768 MiB` limit, `resources.csv`)

In the formal main runs (`r-redis`, `rw_rustfs = 768m`, `checkpoint_frequency = 4`, sampled every `1 s`), `rustfs` did not hit OOM-kill under `250/4` at W1 500/1000 or W2 500/1000/2000, but `memory.current` ran continuously against the ceiling (median **`748.1–764.6 MiB`**, peak **`767.4–768.0 MiB`**). In contrast, during `Step 0 v2` calibration under `checkpoint_frequency = 1` (`768 MiB` limit), `rustfs` was **OOM-killed (`exit_code = 137, oom_killed = true`)** in both W1 `1000` and W2 `500`.

### 3. Kill Timelines in Revision 3 (`768 MiB`, `L1` & `L2` W2 `2000`, `10 s` cgroup v2) vs Surviving `L0`

Both `L1` (`640 MiB` RisingWave block cache) and `L2` (`1792 MiB` block cache) drastically reduced S3 reads vs `L0` (`2.42 / 2.31 GiB` vs `20.31 GiB`), yet **`rustfs` (`768 MiB` limit) was OOM-killed at `t ≈ 577 s`** (`~4.5 min` into the measurement window; `containers_end.json` recorded `exit_code: 137, oom_killed: true`):

| Series (`rw_rustfs = 768m`, W2 `2000`) | `t = 0 s` | `t = 120 s` | `t = 300 s` | `t = 480 s` | `t = 540 s` | `t = 560 s` | `t = 570 s` (last sample) | Final state |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **`L1`** `mem` / `anon` / `file` (`MiB`, `max`) | 76.5 / 60.3 / 12.3 (`0`) | 751.5 / 240.5 / 490.5 (`1,953`) | 742.1 / 356.9 / 364.2 (`12,797`) | 764.2 / 440.4 / 296.9 (`25,919`) | 750.3 / 464.5 / 261.5 (`30,040`) | 763.5 / 452.0 / 288.1 (`31,519`) | 766.3 / **454.2** / 287.9 (`32,015`) | **OOMKilled @ ~577 s** (`exit 137`) |
| **`L2`** `mem` / `anon` / `file` (`MiB`, `max`) | 71.0 / 55.2 / 12.1 (`0`) | 741.2 / 230.4 / 490.7 (`2,777`) | 749.0 / 379.4 / 346.7 (`13,583`) | 758.5 / 499.6 / 231.8 (`27,597`) | 756.8 / 530.2 / 200.8 (`32,355`) | 754.4 / 538.7 / 187.8 (`34,473`) | 763.4 / **534.4** / 204.8 (`35,411`) | **OOMKilled @ ~577 s** (`exit 137`) |
| **`L0`** (comparison, survived to `1247 s`) | 76.4 / 60.4 / 12.0 (`0`) | 707.5 / 212.4 / 474.1 (`1,974`) | 763.2 / 328.9 / 410.3 (`13,600`) | 765.1 / 433.6 / 314.2 (`39,277`) | 762.8 / 465.5 / 279.3 (`64,222`) | — | 765.8 / **573.4** (`t=960s`) → `595.1` peak (`t=1140s`) / `146.5` (`max=582,873`) | Survived (`oom_kill = 0`) |

### 4. Higher-Limit Controls (`1152 MiB` & `1536 MiB`, zero OOM)

| Control run | Limit | Peak `mem_current` | Peak `anon` | Peak `file` | Mid-load → Settle `anon` (`MiB`) | `events.max` | `oom_kill` |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| `calib_b W1 1000` (`250/1`) | 1536 MiB | 1535.9 MiB | **757.8 MiB** | 939.3 MiB | `640.2 (460s) -> 699.5 (912s)` | 11,936 | 0 |
| `selected_b W2 2000` (`250/1`) | 1536 MiB | 1535.7 MiB | **729.9 MiB** | 1202.2 MiB | `727.9 (950s) -> 480.7 (1250s)` | 53,204 | 0 |
| `neutral W1 1000` (`250/1`) | 1152 MiB | 1151.9 MiB | **729.3 MiB** | 664.3 MiB | `653.2 (690s) -> 723.5 (912s)` | 16,064 | 0 |
| `neutral W2 2000` (`250/1`) | 1152 MiB | 1152.0 MiB | **815.4 MiB** | 871.6 MiB | `735.0 (950s) -> 469.4 (1251s)` | 231,688 | 0 |

---

## Standalone S3 Stress Attempt (`rustfs_standalone_repro` — No OOM)

We tried to reproduce the `768 MiB` OOM independently without RisingWave:

- **Setup:** Single `rustfs/rustfs:1.0.7` container pinned to 2 physical cores with `--memory=768m --memory-swap=768m` (`RUSTFS_VOLUMES=/data`, `RUSTFS_CONSOLE_ENABLE=false`).
- **Workload tried:** A client container (`mc` pinned to the remaining 2 physical cores) executed 8 consecutive rounds of `mc mirror` (150 × 2 MiB + 400 × 64 KiB = 325 MiB per round), `mc ls -r`, `mc mirror` back (GET), and `mc rm --recursive --force` on old rounds (total 4,400 objects / ~2.6 GiB written + read + listed + deleted in `~45 s`).
- **Observed cgroup v2 (`5 s` sampling):**

| Elapsed | `mem_current` | `anon` | `file` (page cache) | `events.max` | `oom` | `oom_kill` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `0 s` | 27.2 MiB | 24.2 MiB | 0.0 MiB | 0 | 0 | 0 |
| `5 s` | 462.4 MiB | 114.9 MiB | 332.5 MiB | 0 | 0 | 0 |
| `10 s` | 761.2 MiB | 137.8 MiB | **596.8 MiB** | 471 | 0 | 0 |
| `20 s` | 765.2 MiB | 181.6 MiB | 560.7 MiB | 1,266 | 0 | 0 |
| `30 s` | 720.4 MiB | 179.5 MiB | 517.6 MiB | 2,203 | 0 | 0 |
| `40 s` | 722.9 MiB | 136.4 MiB | 560.0 MiB | 3,120 | 0 | 0 |
| `45 s` | 730.9 MiB | **187.2 MiB** | 521.0 MiB | **3,196** | **0** | **0** |

- **Result:** Although `memory.events.max` reached **`3,196`**, **`oom_kill` stayed `0`** and the container remained `running` (`exit = 0`). `anon` stayed around **~190 MiB (`187.2 MiB` peak)**, with most memory pressure coming from reclaimable kernel `file` page cache (`596.8 MiB` peak).
- **Conclusion on reproducibility:** The `768 MiB` OOM is **only reproduced under the full-stack concurrent workload** (RisingWave Hummock SST state R/W + Lakekeeper/compactor Iceberg writes); standalone `mc` bursts did not trigger OOM.

---

## Draft Comment for `rustfs/rustfs#9145` (Requesting Upstream Assistance)

```markdown
Sharing cgroup v2 (`anon` / `file` / `memory.events`) telemetry from `rustfs/rustfs:1.0.7` (`sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`) under a single-drive Docker deployment (x86_64 Ubuntu 26.04, 2 physical stack cores, `--memory=768m --memory-swap=768m` vs `1152m` / `1536m`).

### What happens
1. **Only under full-stack concurrency (RisingWave v3.1.2 Hummock state store + Iceberg lakehouse writes), `768 MiB` hits OOM-kill (`ExitCode=137, OOMKilled=true`):**
   - `250 ms` barrier / `checkpoint_frequency=1` (`768m`): OOM-killed on both W1 1000 and W2 500.
   - `250 ms` barrier / `checkpoint_frequency=4` (`768m`, W2 2000 with larger RW block caches): `L1` and `L2` both OOM-killed at `t ≈ 577 s` (`L1`: `anon=454.2 MiB, file=287.9 MiB, max=32,015`; `L2`: `anon=534.4 MiB, file=204.8 MiB, max=35,411`), while `file` page cache was actively reclaimed downward (`490.7 -> 204.8 MiB`).
2. **Raising the container ceiling to `1152 MiB` / `1536 MiB` avoids OOM and contrasts with the `1.0.0` THP report (`2026-12-09` comment):**
   - Unlike the `2026-12-09` `1.0.0` report where THP-backed mimalloc arenas kept `anon` ratcheting upward without ever dropping at idle, `1.0.7` already disables THP (`#9211`, confirmed here: `AnonHugePages = 0` in that comment's A/B).
   - Under continuous RisingWave + Iceberg load (`250/1`), `1.0.7` `anon` peaked at `757.8 MiB` (`1536m`, W1 1000) and `815.4 MiB` (`1152m`, W2 2000). Once load stopped during the 300 s drain window, `anon` **partially dropped back to ~`470 MiB`** (`727.9 -> 480.7 MiB` on `1536m`; `735.0 -> 469.4 MiB` on `1152m`), matching the idle-gated reclaim behavior noted in `docs/operations/multipart-memory.md` (*"Continuous traffic can skip reclaim"*) while still leaving a ~`470–481 MiB` post-load baseline.
3. **Standalone S3 stress did NOT reproduce OOM:**
   - Running 8 rounds of `mc mirror` (325 MiB/round of 2 MiB + 64 KiB objects) + `mc ls -r` + GET + `mc rm --recursive --force` against `--memory=768m` hit `memory.events.max = 3,196` with `oom_kill = 0`: `anon` peaked at only `187.2 MiB`, and the rest was reclaimable `file` page cache (`596.8 MiB` peak).

### Request for upstream assistance
Because we could not isolate the OOM with standalone `mc` loops alone (it only reproduces with concurrent RisingWave Hummock range-GETs + frequent small checkpoints + Iceberg writes):
1. Which RustFS runtime metrics / heap-profiling flags on `1.0.7` (or a debug/main build) would best distinguish live in-flight request/GET/EC buffers from deferred mimalloc arena reclaim under nonstop S3 traffic?
2. Is `768 MiB` simply below the expected working-set `anon` requirement for concurrent continuous S3 streaming backends (in which case adding minimum container sizing guidance to `docs/operations/` would help operators)?
```
