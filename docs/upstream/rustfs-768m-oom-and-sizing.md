# `rustfs/rustfs`: Continuous RisingWave S3 traffic hits 768 MiB container OOM (1.0.7), while sequential `mc` does not — `#9145` follow-up & memory-sizing docs suggestion

- **Status:** Draft ready (do **not** publish automatically — recommended as a data comment on open [rustfs/rustfs#9145](https://github.com/rustfs/rustfs/issues/9145) and/or a docs suggestion for container memory sizing, **not** a new duplicate OOM bug report).
- **Component & Version:** `rustfs/rustfs:1.0.7` (`sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`, latest release as of 2026-12-12)
- **Deduplication (checked 2026-12-12):**
  - Open: [rustfs/rustfs#9145](https://github.com/rustfs/rustfs/issues/9145) (*"Single drive 1.0.4: anonymous memory accumulates across list / PUT / DeleteObjects and is never released, OOM at 1.5 GiB after two rounds"*). Maintainer comments on `#9145` ask for `1.0.7` container cgroup `anon` / `file` / `memory.events` traces under mixed S3 write/read/delete traffic.
  - Closed / already in `1.0.7`: `#9211` (disables Linux THP and sets `MIMALLOC_PURGE_DELAY=0` in `1.0.5+`), `#6539` (sets `DEFAULT_ALLOCATOR_RECLAIM_ENABLED = true` in `crates/config/src/constants/runtime.rs:106` of `1.0.7`), `#9086` (`Trino Iceberg write burst`).
  - Relevant docs in `1.0.7`: [`docs/operations/multipart-memory.md`](https://github.com/rustfs/rustfs/blob/1.0.7/docs/operations/multipart-memory.md) explicitly notes: *"The reclaim loop waits for request, delete-tail, scanner, heal, EC and GET-buffer activity to become idle. Continuous traffic can skip reclaim."*
- **Environment:** Single-node, single-drive Docker container (`RUSTFS_VOLUMES=/data`, `RUSTFS_CONSOLE_ENABLE=false`), x86_64 Ubuntu 26.04, 8 vCPU host (2 physical cores pinned to stack via `--cpuset-cpus`), Docker 29, cgroup v2 (`memory.max` = `768m` / `1152m` / `1536m`, no swap).

---

## Summary & Root-Cause Attribution (anon vs page cache)

Under continuous RisingWave v3.1.2 Hummock state-store + Iceberg lakehouse S3 workloads (`rustfs/rustfs:1.0.7` single drive), a **`768 MiB` cgroup limit** suffered repeatable kernel OOM kills (`ExitCode = 137`, `OOMKilled = true`). Sampling cgroup v2 `memory.current`, `memory.stat` (`anon`, `file`), and `memory.events` (`max`, `oom`, `oom_kill`) every 10 s across `768 MiB`, `1152 MiB`, and `1536 MiB` runs shows:

1. **Kernel page cache (`file`) was actively reclaimed, not stuck:** At `768 MiB` without OOM (`L0 W2 1000`), `file` dropped from `435.7 MiB` (`t = 240 s`) to `206.1 MiB` (`t = 940 s`) as `memory.events.max` reached `66,387`. On `L2 W2 2000` (`768 MiB`), `file` dropped from `484.6 MiB` (`t = 140 s`) to `204.8 MiB` (`t = 570 s`) before the container was OOM-killed.
2. **Process anonymous memory (`anon`) drove the `768 MiB` OOM:** Under RisingWave `checkpoint_frequency = 1` (`250 ms` barrier) or high W2 S3 read/write concurrency (`2000 events/s`), `anon` climbed to **`454–574 MiB`** under `768 MiB` (OOM-killed once peak active buffers exceeded the remaining headroom below `768 MiB`), and reached **`699.5–815.4 MiB`** under `1152 MiB` / `1536 MiB` limits (zero OOM).
3. **`anon` partially released when continuous traffic stopped:** On `1536 MiB` (`selected_b W2 2000`), `anon` rose to `727.9 MiB` (`t = 950 s`) during the active 600 s load window and dropped to **`480.7 MiB`** (`t = 1250 s`) during the 300 s settle window; similarly on `1152 MiB` (`neutral W2 2000`), `anon` peaked at `815.4 MiB` (`735.0 MiB` at `t = 950 s`) and returned to **`469.4 MiB`** (`t = 1251 s`). This matches the idle-gated reclaim behavior documented in `docs/operations/multipart-memory.md` (*"Continuous traffic can skip reclaim"*), rather than an unbounded `1.0.4`-style THP leak.

### Cgroup v2 `rustfs_cgroup.csv` evidence across limits (`10 s` sampling)

| Workload / Config | `mem_limit` | Outcome | `t=0s` `anon`/`file` | Mid-load `anon`/`file` | Peak `anon` | End/Idle `anon`/`file` | `events.max` |
| --- | ---: | --- | --- | --- | --- | --- | ---: |
| RW `L0 W2 1000` (250/4) | 768 MiB | Survived | 58.6 / 13.4 MiB | 386.5 / 328.1 (480s) | 537.1 MiB | 537.1 / 206.1 MiB | 66,387 |
| RW `L0 W2 2000` (250/4) | 768 MiB | Survived | 60.4 / 12.0 MiB | 497.0 / 247.8 (630s) | 595.9 MiB | 573.4 / 173.3 MiB | 582,873 |
| RW `L1 W2 2000` (250/4, 640M cache) | 768 MiB | **OOMKilled @ 577s** (`exit 137`) | 60.3 / 12.3 MiB | 420.5 / 318.6 (430s) | 476 MiB | 454.2 / 287.9 (570s) | 32,015 |
| RW `L2 W2 2000` (250/4, 1792M cache) | 768 MiB | **OOMKilled @ 577s** (`exit 137`) | 55.2 / 12.1 MiB | 458.6 / 276.2 (430s) | 560 MiB | 534.4 / 204.8 (570s) | 35,411 |
| RW `calib_b W1 1000` (250/1) | 768 MiB | **OOMKilled** (`exit 137`) | — | — | — | — | — |
| RW `calib_b W1 1000` (250/1) | 1536 MiB | Survived (0 OOM) | 58.9 / 3.7 MiB | 640.2 / 706.5 (460s) | 757.8 MiB | 699.5 / 776.4 MiB | 11,936 |
| RW `selected_b W2 2000` (250/1) | 1536 MiB | Survived (0 OOM) | 56.5 / 3.1 MiB | 727.9 / 688.2 (950s) | 729.9 MiB | **480.7** / 989.7 (1250s) | 53,204 |
| RW `neutral W2 2000` (250/1) | 1152 MiB | Survived (0 OOM) | 56.2 / 3.1 MiB | 735.0 / 390.0 (950s) | **815.4 MiB** | **469.4** / 617.1 (1251s) | 231,688 |
| Standalone `mc` 8 rounds | 768 MiB | Survived (0 OOM) | 24.9 / 0.2 MiB | 162.4 / 556.6 (35s) | **187.2 MiB** | 187.2 / 521.0 (45s) | 3,196 |

*(Note: `Step 0 v2` `250/1` @ `768 MiB` occurred before 10 s cgroup logging was added, and recorded `oom_killed: true, exit_code: 137` via `docker inspect`.)*

---

## Standalone S3 Reproducer Attempt (`768 MiB`, no RisingWave)

We attempted an independent S3-only reproduction without RisingWave using `rustfs/rustfs:1.0.7` capped at `--memory=768m --memory-swap=768m`:

```sh
docker run -d --name rdl-rustfs-repro --cpuset-cpus="0,1,4,5" \
  --memory=768m --memory-swap=768m -v repro-vol:/data \
  -e RUSTFS_ACCESS_KEY=reprokey -e RUSTFS_SECRET_KEY=reprosecret \
  -e RUSTFS_VOLUMES=/data -e RUSTFS_ADDRESS=0.0.0.0:9000 \
  -e RUSTFS_CONSOLE_ENABLE=false \
  rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c
```

A client ran 8 consecutive rounds of `mc mirror` (150 × 2 MiB + 400 × 64 KiB objects = 325 MiB per round), `mc ls -r`, `mc mirror` back (GET), and `mc rm --recursive --force` on old rounds (4,400 objects / ~2.6 GiB S3 writes + reads over 45–51 s).

- **Result:** Did **not** reproduce OOM (`status=running, exit=0, oom_killed=false`). Cgroup `anon` peaked at **`187.2 MiB`** (`196,308,992 B`), `file` peaked at `560.0 MiB`, `memory.events.max = 3196`.
- **Reproduction scope:** **Only reproduced under continuous RisingWave Hummock + Iceberg S3 workload** (`只在 RisingWave 负载下复现`); sequential `mc` object bursts did not sustain enough concurrent in-flight requests / idle-reclaim suppression to push `anon` above ~190 MiB.

---

## Suggested Draft Options (for Reviewer Choice)

Because `anon` partially recovers once continuous RisingWave traffic stops (`735 -> 469 MiB`), the evidence points to **high active working-set + idle-gated reclaim skipping during nonstop S3 traffic** rather than a confirmed unbounded leak in `1.0.7`. Recommended action:

### Option A (Preferred): Data Comment on Open `rustfs/rustfs#9145`

```markdown
Sharing additional `rustfs/rustfs:1.0.7` (`sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`) single-drive cgroup v2 (`anon` / `file` / `memory.events`) measurements from a streaming benchmark workload (RisingWave v3.1.2 Hummock + Iceberg lakehouse, x86_64 Ubuntu 26.04, 2 physical stack cores):

- At `768 MiB` (`--memory=768m`, no swap), continuous S3 traffic (`checkpoint_frequency=1` @ 250 ms barrier, or W2 `2000 events/s` under `640m`/`1792m` RisingWave block caches) OOM-killed RustFS (`exit 137, OOMKilled=true`). `file` page cache was reclaimed down (`484.6 -> 204.8 MiB`) while `anon` reached `454–574 MiB` before the kill.
- Raising only `--memory` to `1152 MiB` / `1536 MiB` eliminated OOMs across all runs: `anon` peaked at `758–815 MiB` during continuous writes/reads, and **dropped partially from `735.0 -> 469.4 MiB` (`1152m`) and `727.9 -> 480.7 MiB` (`1536m`) during a 300 s settle/drain phase**.
- Standalone sequential `mc mirror` + `ls` + GET + `rm` (8 rounds, 4,400 objects, ~2.6 GiB in ~50 s) under `768 MiB` peaked at only `187.2 MiB` `anon` with no OOM.

Consistent with `docs/operations/multipart-memory.md` ("Continuous traffic can skip reclaim"), 1.0.7 appears to recover `anon` once traffic subsides, but active continuous-streaming concurrency can still require >768 MiB container headroom (~1–1.5 GiB). Would it make sense to document a minimum container memory recommendation for continuous S3/streaming backends, or add a bounded idle-reclaim/allocator check even under nonstop traffic?
```

### Option B: Documentation Issue — Add Container Memory Sizing Guidance (`docs/operations/`)

- **Title:** `docs(operations): document minimum container memory recommendations for continuous S3 streaming workloads (e.g. >768 MiB)`
- **Summary:** `docs/operations/multipart-memory.md` (and `docker-compose.yml`) explains reclaim behavior on `1.0.7` (*"Continuous traffic can skip reclaim"*) but does not state practical container memory floors when serving nonstop streaming state stores (such as RisingWave Hummock checkpoints + continuous range GETs), where `anon` reaches `700–815 MiB` and triggers OOM kills at `768 MiB` while running cleanly at `1152–1536 MiB`.
