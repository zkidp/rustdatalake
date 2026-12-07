# rustdatalake Benchmark Results (cloud)

- **Run timestamp (UTC):** `2026-12-06T20:40:13Z`
- **Git commit:** `87c04d51735c` (dirty: `false`)
- **Profile:** `cloud` (scales: SF1, SF10)
- **Seed:** `20261206` | **Sampler:** `cgroup-v2` | **Warm rounds:** 5
- **Raw data:** Primary [`cloud/gcp-manual-20261206/`](cloud/gcp-manual-20261206/) | Repeat [`cloud/20261207t000351z-repeat/`](cloud/20261207t000351z-repeat/) (both include `summary.csv`, `summary.orig.csv`, `queries.csv`, `resources.csv`, `manifest.json`, and `raw/` stderr/stdout captures for failed queries)

## Key Findings and Caveats

All headline figures below are from the primary cloud run (`gcp-manual-20261206`, commit `87c04d5`, `--profile cloud`, 8 CPUs / 28 GiB per-stack cgroup budget) unless noted otherwise.

- **Query latency (R vs `j/tuned`):** On warm-round total medians across all 22 TPC-H queries, Stack R (RustFS + Lakekeeper + DataFusion) completes in **`6.06 s`** vs **`28.95 s`** for `j/tuned` (**`4.78×`** / **4.8×** faster) at SF1, and **`68.65 s`** vs **`190.30 s`** (**`2.77×`** / **2.8×** faster) at SF10.
- **CPU seconds (SF10):** Across 1 cold + 5 warm rounds at SF10, full-stack CPU time is **`1,466.82 s`** (~1,467 s) for Stack R, **`1,298.90 s`** for Stack M, and **`6,224.45 s`** (~6,224 s, `4.24×` Stack R) for `j/tuned`.
- **Peak memory (SF10 vs SF1):** At SF10, median peak memory across the three completed stacks is close (**~13.7–14.1 GiB**): Stack R **`14,093.4 MiB` (`13.76 GiB`)**, Stack M **`14,451.7 MiB` (`14.11 GiB`)**, and `j/tuned` **`13,999.5 MiB` (`13.67 GiB`)**. At SF1, median peak memory is `1,083.8 MiB` (R), `1,345.6 MiB` (M), `3,457.8 MiB` (`j/default`), and `9,443.6 MiB` (`j/tuned`).
- **Reproducibility (`--compare` against `20261207t000351z-repeat`):**
  - All **7/7** comparable warm-round total medians are within **±15%** (largest deviation: Stack M SF1 at **`+8.23%`**, `4.59 s` vs `4.97 s`; SF10 deviations are `-0.51%` for R, `-1.67%` for M, and `-0.38%` for `j/tuned`).
  - For per-query warm execution medians (`exec_ms`), **9/176** entries exceed **±15%**, plus **1 `MISSING`** entry (`SF10 j/default q21`, where the repeat run had 0/5 warm `MATCH` due to OOM). Stack R (SF1 & SF10), Stack M (SF10), and `j/tuned` (SF1 & SF10) have **0** queries exceeding ±15%. The 9 exceeding entries and 1 `MISSING` entry are listed verbatim below (and preserved in full in [Reproducibility Comparison](#reproducibility-comparison)):
    - **M / `default` SF1 (3 sub-second queries):** `q06` (`109.6 → 128.2 ms`, **`+16.99%`**), `q09` (`265.3 → 309.1 ms`, **`+16.51%`**), `q11` (`68.7 → 84.5 ms`, **`+22.86%`**).
    - **J / `default` SF1 (2 queries):** `q08` (`1,270.0 → 1,470.0 ms`, **`+15.75%`**), `q19` (`1,216.0 → 1,531.0 ms`, **`+25.90%`**).
    - **J / `default` SF10 (4 queries > 15% + 1 `MISSING`):** `q02` (`3,993.0 → 4,698.0 ms`, **`+17.66%`**), `q06` (`4,953.0 → 6,136.0 ms`, **`+23.88%`**), `q16` (`4,259.5 → 5,156.0 ms`, **`+21.05%`**), `q17` (`33,617.0 → 38,725.0 ms`, **`+15.19%`**); `q21` **`MISSING`** (`33,648.0 ms` in primary vs all 5 warm rounds `FAIL` in repeat).
- **Non-identical VMs / regions between the two runs:** The primary run (`gcp-manual-20261206`, 2026-12-06 20:38–22:50 UTC) executed on a manually created `c3-standard-8` VM in **`us-west1-b`** (no `run-info.json`; hardware/OS metadata comes from `manifest.json`). The repeat run (`20261207t000351z-repeat`, 2026-12-07 00:03–02:16 UTC) executed on a second manually created `c3-standard-8` VM in **`us-central1-b`**, following the same steps as `deploy/gcp/startup.sh` (hence it also has `run-info.json`, `vm-meta.env`, and `bench.log`); neither VM was created by `deploy/gcp/run.sh`. Both VMs ran the same CPU model, OS, kernel, Docker version, and Git commit.
- **`j/default` SF10 out-of-memory failures:** Under Spark's default 1 GB driver heap, `j/default` at SF10 recorded **14 `FAIL`** (`118/0/14`) in the primary run and **20 `FAIL`** (`112/0/20`) in the repeat run, all caused by `java.lang.OutOfMemoryError: Java heap space` / `UNABLE_TO_ACQUIRE_MEMORY`. Which specific queries fail varies across runs (raw Spark stderr/stdout logs are archived under `cloud/<run>/raw/`). Per [DESIGN.md](../docs/DESIGN.md), failures are reported without retries or configuration changes. By contrast, **`j/tuned` passed `132/0/0` (`MATCH`) in both runs** at both SF1 and SF10.
- **Stack R is slower than Stack M:** On warm-round medians, Stack R (RustFS) is **`1.32×` (primary) / `1.22×` (repeat)** slower than Stack M (MinIO) at SF1 (`6.06 s` vs `4.59 s`; `6.08 s` vs `4.97 s`) and **`1.37×` (primary) / `1.38×` (repeat)** slower at SF10 (`68.65 s` vs `50.23 s`; `68.30 s` vs `49.39 s`). Root-cause analysis is documented in [docs/reports/T20.md](../docs/reports/T20.md) (RustFS 1.0.7 incurs `2.4×–3.25×` higher kernel CPU and `~2.3×` higher TTFB than MinIO on cached Parquet range-GETs) and tracked upstream in [rustfs/rustfs#10059](https://github.com/rustfs/rustfs/issues/10059).
- **Artifact / image volume accounting** (see [docs/reports/T22.md](../docs/reports/T22.md)):
  - Container image volumes (`container_images_bytes`) use the **`linux/amd64` compressed download size** (OCI/Docker manifest config + layers, deduplicated by blob digest across images within each stack; independent of Docker version and storage driver): R `417,482,438 B` (`398.1 MiB`), M `342,252,987 B` (`326.4 MiB`), J `1,683,513,198 B` (`1,605.5 MiB`). Original pre-backfill local-store readings are preserved in each run's `summary.orig.csv`.
  - For Stacks R and M, `image_total_bytes` (`601.9 MiB` and `530.2 MiB`) additionally includes the host `rdl` release binary (`213,686,768 B` / `203.8 MiB`) measured **uncompressed**; this accounting is conservative against R and M.
  - For Stack J, the two locally built images (`rdl-bench-hms:3.1.3` and `rdl-bench-spark:4.1.4-iceberg-1.12.0`) are computed as the pinned base images (`apache/hive:3.1.3` + `apache/spark:4.1.4`, deduplicated with `minio` and `postgres`) plus the **3 pinned Maven JARs** (`postgresql-42.7.15.jar`, `iceberg-spark-runtime-4.1_2.13-1.12.0.jar`, `iceberg-aws-bundle-1.12.0.jar`), excluding layers created by other Dockerfile steps.

## Machine Specification

| Field | Primary Run (`gcp-manual-20261206`) | Repeat Run (`20261207t000351z-repeat`) |
| --- | --- | --- |
| Cloud / Instance | Google Cloud `c3-standard-8` (on-demand) | Google Cloud `c3-standard-8` (`STANDARD` / on-demand) |
| Zone | `us-west1-b` | `us-central1-b` |
| Provisioning | Manually created VM (no `run-info.json`; hardware/OS fields taken from `manifest.json`) | Manually created VM, run with the same steps as `deploy/gcp/startup.sh` (includes `run-info.json`, `vm-meta.env`, `bench.log`) |
| Boot disk | `HYPERDISK-BALANCED`, `120GB` (from the T16 report; not recorded in `manifest.json`) | `PERSISTENT-BALANCED`, `120GB` |
| Window (UTC) | `2026-12-06 20:38–22:50` (`manifest.json` timestamp `2026-12-06T20:40:13Z`) | `2026-12-07 00:03:51–02:16:05` (`manifest.json` timestamp `2026-12-07T00:05:31Z`) |
| CPU | Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz | Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz |
| CPU cores | 8 | 8 |
| Memory | 31.33 GiB (`33,644,912,640 B`) | 31.33 GiB (`33,644,908,544 B`) |
| OS | Ubuntu 26.04.1 LTS | Ubuntu 26.04.1 LTS (`ubuntu-2604-resolute-amd64-v20261205`) |
| Kernel | 7.0.0-1021-gcp | 7.0.0-1021-gcp |
| Architecture | x86_64 | x86_64 |
| Docker | 29.10.1 | 29.10.1 |
| Docker Compose | 5.8.1 | 5.8.1 |

## Methodology

Full benchmark rules, stack definitions, and fairness constraints are documented in [DESIGN.md](../docs/DESIGN.md).

- **Stacks compared:**
  - **R (all-Rust):** RustFS + Lakekeeper + Postgres + DataFusion (`rdl-sql`)
  - **M (ablation):** MinIO + Lakekeeper + Postgres + DataFusion (`rdl-sql`)
  - **J (JVM baseline):** MinIO + Hive Metastore + Postgres + Spark SQL + Iceberg (both `default` and `tuned` configurations)
- **Rounds:** 1 cold round + 5 warm rounds per stack/config/scale in deterministic pseudo-random order (seed `20261206`). No outlier trimming; medians and min–max ranges are reported as observed.
- **Idle measurement:** 300 s idle settle period after seeding, sampling cgroup memory every 1000 ms.
- **Correctness:** every query result is compared row-by-row against reference answers (numeric tolerance `1e-6`). `MISMATCH` and `FAIL` rows are excluded from latency medians and counted explicitly.
- **Network note:** DataFusion worker container uses --network host; Spark runs on Compose bridge network (rdl-j).
- **Artifact volume metric:** compressed download size from `linux/amd64` OCI/Docker image manifests (config + layers, deduplicated by blob digest across images within each stack; independent of Docker version and storage driver). Stacks R and M also add the host `rdl` binary (`rdl_binary_bytes`); Stack J adds the 3 pinned Maven JARs baked into its HMS/Spark images.
- **Per-stack cgroup budget:** 8.00 CPUs, 28 GiB RAM total per stack:

| Stack | Service | CPUs | Memory (MiB) |
| --- | --- | ---: | ---: |
| j | hive-metastore | 0.75 | 3072 |
| j | minio | 1.25 | 4096 |
| j | postgres | 0.50 | 1024 |
| j | spark | 5.50 | 20480 |
| m | datafusion | 5.50 | 20480 |
| m | lakekeeper | 0.75 | 3072 |
| m | minio | 1.25 | 4096 |
| m | postgres | 0.50 | 1024 |
| r | datafusion | 5.50 | 20480 |
| r | lakekeeper | 0.75 | 3072 |
| r | postgres | 0.50 | 1024 |
| r | rustfs | 1.25 | 4096 |

## Charts

### Idle and Peak Memory

![Idle and Peak Memory](charts/memory.svg)

### Cold Start Time

![Cold Start Time](charts/cold_start.svg)

### TPC-H 22-Query Warm Latency (Log Scale)

#### SF1

![TPC-H SF1 Warm Query Latency](charts/tpch_latency_sf1.svg)

#### SF10

![TPC-H SF10 Warm Query Latency](charts/tpch_latency_sf10.svg)

## Summary

| Scale | Stack | Config | Status | Cold Start (s) | Seed (s) | Idle Mem Med [min–max] (MiB) | Peak Mem Med [min–max] (MiB) | Warm Round Med [min–max] (s) | CPU Total (s) | Artifact Total (MiB) | MATCH/MISMATCH/FAIL |
| --- | --- | --- | --- | ---: | ---: | --- | --- | --- | ---: | ---: | --- |
| SF1 | r | default | OK | 18.15 | 10.22 | 487.3 [486.7–490.8] | 1083.8 [943.0–1616.2] | 6.06 [6.05–6.12] | 131.47 | 601.9 | 132/0/0 |
| SF1 | m | default | OK | 13.07 | 9.64 | 510.5 [509.2–514.7] | 1345.6 [1180.0–1833.2] | 4.59 [4.59–4.64] | 116.70 | 530.2 | 132/0/0 |
| SF1 | j | tuned | OK | 55.23 | 39.88 | 1082.0 [1081.5–1082.6] | 9443.6 [7285.5–11200.2] | 28.95 [27.57–29.82] | 864.50 | 1605.5 | 132/0/0 |
| SF1 | j | default | OK | 49.62 | 30.88 | 1075.9 [1075.4–1077.0] | 3457.8 [3201.4–3540.2] | 34.97 [33.63–37.12] | 1184.80 | 1605.5 | 132/0/0 |
| SF10 | r | default | OK | 13.10 | 101.79 | 3117.0 [3116.6–3119.7] | 14093.4 [13784.2–14324.8] | 68.65 [68.24–69.01] | 1466.82 | 601.9 | 132/0/0 |
| SF10 | m | default | OK | 13.08 | 96.48 | 3162.1 [3161.8–3162.5] | 14451.7 [13839.3–14629.2] | 50.23 [50.05–50.30] | 1298.90 | 530.2 | 132/0/0 |
| SF10 | j | tuned | OK | 49.82 | 118.57 | 3738.0 [3737.4–3738.6] | 13999.5 [13482.2–14634.5] | 190.30 [188.56–192.91] | 6224.45 | 1605.5 | 132/0/0 |
| SF10 | j | default | FAIL | 47.69 | 118.83 | 3720.0 [3719.4–3724.1] | 8268.9 [8106.7–13445.5] | — | 10809.15 | 1605.5 | 118/0/14 |

## Artifact Volume and CPU Seconds

| Scale | Stack | Config | Compressed Images (MiB) | `rdl` Binary (MiB) | Total Artifact (MiB) | CPU Total (s) | CPU / Round Med [min–max] (s) |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| SF1 | r | default | 398.1 | 203.8 | 601.9 | 131.47 | 21.83 [21.58–22.60] |
| SF1 | m | default | 326.4 | 203.8 | 530.2 | 116.70 | 19.27 [19.17–20.46] |
| SF1 | j | tuned | 1605.5 | — | 1605.5 | 864.50 | 130.93 [122.16–211.86] |
| SF1 | j | default | 1605.5 | — | 1605.5 | 1184.80 | 184.45 [174.81–264.94] |
| SF10 | r | default | 398.1 | 203.8 | 601.9 | 1466.82 | 244.32 [243.55–246.44] |
| SF10 | m | default | 326.4 | 203.8 | 530.2 | 1298.90 | 215.94 [215.46–219.88] |
| SF10 | j | tuned | 1605.5 | — | 1605.5 | 6224.45 | 1019.02 [1003.98–1140.10] |
| SF10 | j | default | 1605.5 | — | 1605.5 | 10809.15 | 1805.50 [1711.27–1919.86] |

> **Artifact volume accounting (`summary.csv`):** `container_images_bytes` is the `linux/amd64` compressed download size (OCI/Docker manifest config + layers, **deduplicated by blob digest** across images within each stack; for Stack J, includes the 3 pinned Maven JARs baked into HMS/Spark). `rdl_binary_bytes` is the host `rdl` binary mounted into R/M workers. `image_total_bytes = container_images_bytes + rdl_binary_bytes`.

## Reproducibility Comparison

Primary run: `2026-12-06T20:40:13Z` vs Rerun: `2026-12-07T00:05:31Z` (threshold: ±15%)
Warm round medians exceeding ±15%: **0/7** | Single-query medians exceeding ±15%: **9/176**

### Warm Round Total Median Deviation

| Scale | Stack | Config | Primary (s) | Rerun (s) | Delta (s) | Deviation (%) | Status |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| SF1 | r | default | 6.06 | 6.08 | +0.02 | +0.38% | OK |
| SF1 | m | default | 4.59 | 4.97 | +0.38 | +8.23% | OK |
| SF1 | j | tuned | 28.95 | 29.38 | +0.43 | +1.48% | OK |
| SF1 | j | default | 34.97 | 36.86 | +1.89 | +5.41% | OK |
| SF10 | r | default | 68.65 | 68.30 | -0.35 | -0.51% | OK |
| SF10 | m | default | 50.23 | 49.39 | -0.84 | -1.67% | OK |
| SF10 | j | tuned | 190.30 | 189.57 | -0.73 | -0.38% | OK |

### Per-Query Warm Median Deviation (ms)

| Scale | Stack | Config | Query | Primary (ms) | Rerun (ms) | Delta (ms) | Deviation (%) | Status |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| SF1 | r | default | q01 | 292.1 | 305.5 | +13.4 | +4.59% | OK |
| SF1 | r | default | q02 | 98.5 | 96.2 | -2.3 | -2.34% | OK |
| SF1 | r | default | q03 | 294.8 | 323.2 | +28.3 | +9.61% | OK |
| SF1 | r | default | q04 | 216.7 | 192.8 | -23.8 | -11.01% | OK |
| SF1 | r | default | q05 | 286.8 | 274.6 | -12.2 | -4.26% | OK |
| SF1 | r | default | q06 | 140.6 | 141.1 | +0.5 | +0.37% | OK |
| SF1 | r | default | q07 | 382.1 | 391.3 | +9.2 | +2.40% | OK |
| SF1 | r | default | q08 | 279.8 | 285.9 | +6.1 | +2.19% | OK |
| SF1 | r | default | q09 | 326.6 | 335.7 | +9.2 | +2.81% | OK |
| SF1 | r | default | q10 | 333.3 | 323.4 | -9.8 | -2.95% | OK |
| SF1 | r | default | q11 | 79.1 | 78.4 | -0.7 | -0.88% | OK |
| SF1 | r | default | q12 | 269.1 | 251.7 | -17.4 | -6.47% | OK |
| SF1 | r | default | q13 | 131.1 | 132.2 | +1.1 | +0.83% | OK |
| SF1 | r | default | q14 | 233.4 | 251.0 | +17.6 | +7.52% | OK |
| SF1 | r | default | q15 | 368.1 | 351.7 | -16.5 | -4.48% | OK |
| SF1 | r | default | q16 | 38.4 | 38.1 | -0.3 | -0.73% | OK |
| SF1 | r | default | q17 | 428.8 | 422.5 | -6.3 | -1.46% | OK |
| SF1 | r | default | q18 | 497.1 | 494.1 | -3.0 | -0.60% | OK |
| SF1 | r | default | q19 | 313.8 | 316.0 | +2.2 | +0.71% | OK |
| SF1 | r | default | q20 | 239.9 | 252.0 | +12.2 | +5.07% | OK |
| SF1 | r | default | q21 | 696.6 | 760.4 | +63.8 | +9.17% | OK |
| SF1 | r | default | q22 | 53.1 | 54.0 | +0.9 | +1.76% | OK |
| SF1 | m | default | q01 | 283.2 | 295.0 | +11.9 | +4.19% | OK |
| SF1 | m | default | q02 | 83.3 | 89.6 | +6.3 | +7.58% | OK |
| SF1 | m | default | q03 | 175.0 | 186.2 | +11.2 | +6.41% | OK |
| SF1 | m | default | q04 | 168.7 | 176.3 | +7.6 | +4.49% | OK |
| SF1 | m | default | q05 | 190.3 | 200.9 | +10.5 | +5.54% | OK |
| SF1 | m | default | q06 | 109.6 | 128.2 | +18.6 | +16.99% | **> 15%** |
| SF1 | m | default | q07 | 270.6 | 276.3 | +5.7 | +2.11% | OK |
| SF1 | m | default | q08 | 207.9 | 228.7 | +20.8 | +10.02% | OK |
| SF1 | m | default | q09 | 265.3 | 309.1 | +43.8 | +16.51% | **> 15%** |
| SF1 | m | default | q10 | 234.6 | 255.0 | +20.3 | +8.66% | OK |
| SF1 | m | default | q11 | 68.7 | 84.5 | +15.7 | +22.86% | **> 15%** |
| SF1 | m | default | q12 | 242.5 | 236.5 | -6.0 | -2.47% | OK |
| SF1 | m | default | q13 | 118.9 | 123.5 | +4.6 | +3.85% | OK |
| SF1 | m | default | q14 | 154.6 | 134.9 | -19.7 | -12.75% | OK |
| SF1 | m | default | q15 | 218.2 | 236.2 | +18.0 | +8.25% | OK |
| SF1 | m | default | q16 | 36.3 | 38.1 | +1.8 | +4.94% | OK |
| SF1 | m | default | q17 | 368.9 | 369.5 | +0.7 | +0.18% | OK |
| SF1 | m | default | q18 | 432.7 | 482.2 | +49.5 | +11.44% | OK |
| SF1 | m | default | q19 | 233.9 | 252.9 | +18.9 | +8.10% | OK |
| SF1 | m | default | q20 | 164.9 | 186.0 | +21.1 | +12.77% | OK |
| SF1 | m | default | q21 | 511.6 | 550.2 | +38.6 | +7.54% | OK |
| SF1 | m | default | q22 | 46.4 | 48.6 | +2.2 | +4.69% | OK |
| SF1 | j | tuned | q01 | 2590.0 | 2626.0 | +36.0 | +1.39% | OK |
| SF1 | j | tuned | q02 | 505.0 | 516.0 | +11.0 | +2.18% | OK |
| SF1 | j | tuned | q03 | 1231.0 | 1095.0 | -136.0 | -11.05% | OK |
| SF1 | j | tuned | q04 | 1297.0 | 1404.0 | +107.0 | +8.25% | OK |
| SF1 | j | tuned | q05 | 1681.0 | 1595.0 | -86.0 | -5.12% | OK |
| SF1 | j | tuned | q06 | 632.0 | 620.0 | -12.0 | -1.90% | OK |
| SF1 | j | tuned | q07 | 1793.0 | 1835.0 | +42.0 | +2.34% | OK |
| SF1 | j | tuned | q08 | 1046.0 | 1184.0 | +138.0 | +13.19% | OK |
| SF1 | j | tuned | q09 | 1613.0 | 1705.0 | +92.0 | +5.70% | OK |
| SF1 | j | tuned | q10 | 1480.0 | 1543.0 | +63.0 | +4.26% | OK |
| SF1 | j | tuned | q11 | 602.0 | 589.0 | -13.0 | -2.16% | OK |
| SF1 | j | tuned | q12 | 1323.0 | 1461.0 | +138.0 | +10.43% | OK |
| SF1 | j | tuned | q13 | 1454.0 | 1633.0 | +179.0 | +12.31% | OK |
| SF1 | j | tuned | q14 | 706.0 | 682.0 | -24.0 | -3.40% | OK |
| SF1 | j | tuned | q15 | 791.0 | 884.0 | +93.0 | +11.76% | OK |
| SF1 | j | tuned | q16 | 768.0 | 786.0 | +18.0 | +2.34% | OK |
| SF1 | j | tuned | q17 | 2066.0 | 2015.0 | -51.0 | -2.47% | OK |
| SF1 | j | tuned | q18 | 1654.0 | 1678.0 | +24.0 | +1.45% | OK |
| SF1 | j | tuned | q19 | 1191.0 | 1241.0 | +50.0 | +4.20% | OK |
| SF1 | j | tuned | q20 | 842.0 | 789.0 | -53.0 | -6.29% | OK |
| SF1 | j | tuned | q21 | 2920.0 | 2896.0 | -24.0 | -0.82% | OK |
| SF1 | j | tuned | q22 | 801.0 | 902.0 | +101.0 | +12.61% | OK |
| SF1 | j | default | q01 | 3336.0 | 3439.0 | +103.0 | +3.09% | OK |
| SF1 | j | default | q02 | 643.0 | 657.0 | +14.0 | +2.18% | OK |
| SF1 | j | default | q03 | 1453.0 | 1523.0 | +70.0 | +4.82% | OK |
| SF1 | j | default | q04 | 1140.0 | 1272.0 | +132.0 | +11.58% | OK |
| SF1 | j | default | q05 | 1892.0 | 2003.0 | +111.0 | +5.87% | OK |
| SF1 | j | default | q06 | 643.0 | 560.0 | -83.0 | -12.91% | OK |
| SF1 | j | default | q07 | 2048.0 | 2157.0 | +109.0 | +5.32% | OK |
| SF1 | j | default | q08 | 1270.0 | 1470.0 | +200.0 | +15.75% | **> 15%** |
| SF1 | j | default | q09 | 2248.0 | 2368.0 | +120.0 | +5.34% | OK |
| SF1 | j | default | q10 | 1656.0 | 1756.0 | +100.0 | +6.04% | OK |
| SF1 | j | default | q11 | 672.0 | 682.0 | +10.0 | +1.49% | OK |
| SF1 | j | default | q12 | 1207.0 | 1251.0 | +44.0 | +3.65% | OK |
| SF1 | j | default | q13 | 1348.0 | 1475.0 | +127.0 | +9.42% | OK |
| SF1 | j | default | q14 | 748.0 | 708.0 | -40.0 | -5.35% | OK |
| SF1 | j | default | q15 | 920.0 | 938.0 | +18.0 | +1.96% | OK |
| SF1 | j | default | q16 | 882.0 | 909.0 | +27.0 | +3.06% | OK |
| SF1 | j | default | q17 | 2363.0 | 2549.0 | +186.0 | +7.87% | OK |
| SF1 | j | default | q18 | 3449.0 | 3741.0 | +292.0 | +8.47% | OK |
| SF1 | j | default | q19 | 1216.0 | 1531.0 | +315.0 | +25.90% | **> 15%** |
| SF1 | j | default | q20 | 1017.0 | 1010.0 | -7.0 | -0.69% | OK |
| SF1 | j | default | q21 | 3690.0 | 3818.0 | +128.0 | +3.47% | OK |
| SF1 | j | default | q22 | 755.0 | 760.0 | +5.0 | +0.66% | OK |
| SF10 | r | default | q01 | 2857.9 | 2863.4 | +5.4 | +0.19% | OK |
| SF10 | r | default | q02 | 861.7 | 845.7 | -16.1 | -1.86% | OK |
| SF10 | r | default | q03 | 3238.0 | 3209.8 | -28.2 | -0.87% | OK |
| SF10 | r | default | q04 | 2073.7 | 2056.3 | -17.4 | -0.84% | OK |
| SF10 | r | default | q05 | 3758.9 | 3787.7 | +28.8 | +0.76% | OK |
| SF10 | r | default | q06 | 1595.5 | 1576.9 | -18.6 | -1.16% | OK |
| SF10 | r | default | q07 | 4639.5 | 4647.3 | +7.8 | +0.17% | OK |
| SF10 | r | default | q08 | 3643.5 | 3621.0 | -22.4 | -0.62% | OK |
| SF10 | r | default | q09 | 4220.2 | 4190.3 | -29.9 | -0.71% | OK |
| SF10 | r | default | q10 | 3303.2 | 3297.0 | -6.2 | -0.19% | OK |
| SF10 | r | default | q11 | 785.9 | 766.1 | -19.7 | -2.51% | OK |
| SF10 | r | default | q12 | 2530.1 | 2572.0 | +41.9 | +1.66% | OK |
| SF10 | r | default | q13 | 1314.3 | 1302.9 | -11.4 | -0.87% | OK |
| SF10 | r | default | q14 | 2847.1 | 2822.1 | -25.0 | -0.88% | OK |
| SF10 | r | default | q15 | 4123.9 | 4086.0 | -37.9 | -0.92% | OK |
| SF10 | r | default | q16 | 272.3 | 274.9 | +2.6 | +0.96% | OK |
| SF10 | r | default | q17 | 5328.9 | 5232.2 | -96.8 | -1.82% | OK |
| SF10 | r | default | q18 | 5627.6 | 5627.0 | -0.5 | -0.01% | OK |
| SF10 | r | default | q19 | 3323.0 | 3245.5 | -77.5 | -2.33% | OK |
| SF10 | r | default | q20 | 3142.4 | 3078.8 | -63.6 | -2.02% | OK |
| SF10 | r | default | q21 | 8730.8 | 8712.5 | -18.2 | -0.21% | OK |
| SF10 | r | default | q22 | 514.2 | 508.2 | -6.0 | -1.16% | OK |
| SF10 | m | default | q01 | 2784.7 | 2760.4 | -24.3 | -0.87% | OK |
| SF10 | m | default | q02 | 730.3 | 721.8 | -8.5 | -1.17% | OK |
| SF10 | m | default | q03 | 2203.2 | 2172.2 | -31.0 | -1.41% | OK |
| SF10 | m | default | q04 | 1886.2 | 1878.4 | -7.8 | -0.42% | OK |
| SF10 | m | default | q05 | 2103.1 | 2059.7 | -43.4 | -2.06% | OK |
| SF10 | m | default | q06 | 1119.4 | 1137.7 | +18.4 | +1.64% | OK |
| SF10 | m | default | q07 | 3047.4 | 3005.5 | -41.9 | -1.37% | OK |
| SF10 | m | default | q08 | 2246.4 | 2218.4 | -28.0 | -1.25% | OK |
| SF10 | m | default | q09 | 3091.1 | 2980.1 | -111.0 | -3.59% | OK |
| SF10 | m | default | q10 | 2464.0 | 2455.0 | -9.0 | -0.37% | OK |
| SF10 | m | default | q11 | 697.2 | 659.2 | -38.0 | -5.45% | OK |
| SF10 | m | default | q12 | 2214.8 | 2197.2 | -17.6 | -0.79% | OK |
| SF10 | m | default | q13 | 1139.7 | 1111.9 | -27.8 | -2.44% | OK |
| SF10 | m | default | q14 | 1459.5 | 1423.7 | -35.9 | -2.46% | OK |
| SF10 | m | default | q15 | 2495.5 | 2474.9 | -20.6 | -0.83% | OK |
| SF10 | m | default | q16 | 258.5 | 248.1 | -10.5 | -4.05% | OK |
| SF10 | m | default | q17 | 3760.3 | 3632.8 | -127.6 | -3.39% | OK |
| SF10 | m | default | q18 | 5668.7 | 5587.2 | -81.5 | -1.44% | OK |
| SF10 | m | default | q19 | 2297.1 | 2243.6 | -53.5 | -2.33% | OK |
| SF10 | m | default | q20 | 1719.8 | 1672.9 | -46.9 | -2.73% | OK |
| SF10 | m | default | q21 | 6391.7 | 6326.3 | -65.4 | -1.02% | OK |
| SF10 | m | default | q22 | 386.8 | 361.4 | -25.4 | -6.57% | OK |
| SF10 | j | tuned | q01 | 21467.0 | 21640.0 | +173.0 | +0.81% | OK |
| SF10 | j | tuned | q02 | 2646.0 | 2488.0 | -158.0 | -5.97% | OK |
| SF10 | j | tuned | q03 | 7118.0 | 7104.0 | -14.0 | -0.20% | OK |
| SF10 | j | tuned | q04 | 5717.0 | 5511.0 | -206.0 | -3.60% | OK |
| SF10 | j | tuned | q05 | 11538.0 | 11578.0 | +40.0 | +0.35% | OK |
| SF10 | j | tuned | q06 | 4163.0 | 4140.0 | -23.0 | -0.55% | OK |
| SF10 | j | tuned | q07 | 10940.0 | 10984.0 | +44.0 | +0.40% | OK |
| SF10 | j | tuned | q08 | 6122.0 | 6024.0 | -98.0 | -1.60% | OK |
| SF10 | j | tuned | q09 | 12204.0 | 12435.0 | +231.0 | +1.89% | OK |
| SF10 | j | tuned | q10 | 8970.0 | 8691.0 | -279.0 | -3.11% | OK |
| SF10 | j | tuned | q11 | 1761.0 | 1714.0 | -47.0 | -2.67% | OK |
| SF10 | j | tuned | q12 | 5863.0 | 5731.0 | -132.0 | -2.25% | OK |
| SF10 | j | tuned | q13 | 7903.0 | 7666.0 | -237.0 | -3.00% | OK |
| SF10 | j | tuned | q14 | 4661.0 | 4661.0 | +0.0 | +0.00% | OK |
| SF10 | j | tuned | q15 | 4677.0 | 4705.0 | +28.0 | +0.60% | OK |
| SF10 | j | tuned | q16 | 3266.0 | 3366.0 | +100.0 | +3.06% | OK |
| SF10 | j | tuned | q17 | 18658.0 | 18468.0 | -190.0 | -1.02% | OK |
| SF10 | j | tuned | q18 | 19679.0 | 19751.0 | +72.0 | +0.37% | OK |
| SF10 | j | tuned | q19 | 6259.0 | 6113.0 | -146.0 | -2.33% | OK |
| SF10 | j | tuned | q20 | 4375.0 | 4238.0 | -137.0 | -3.13% | OK |
| SF10 | j | tuned | q21 | 18690.0 | 18755.0 | +65.0 | +0.35% | OK |
| SF10 | j | tuned | q22 | 3866.0 | 3776.0 | -90.0 | -2.33% | OK |
| SF10 | j | default | q01 | 23306.0 | 24296.0 | +990.0 | +4.25% | OK |
| SF10 | j | default | q02 | 3993.0 | 4698.0 | +705.0 | +17.66% | **> 15%** |
| SF10 | j | default | q03 | 13683.0 | 14422.0 | +739.0 | +5.40% | OK |
| SF10 | j | default | q04 | 10627.5 | 11224.0 | +596.5 | +5.61% | OK |
| SF10 | j | default | q05 | 21053.0 | 21025.0 | -28.0 | -0.13% | OK |
| SF10 | j | default | q06 | 4953.0 | 6136.0 | +1183.0 | +23.88% | **> 15%** |
| SF10 | j | default | q07 | 20361.0 | 22445.0 | +2084.0 | +10.24% | OK |
| SF10 | j | default | q08 | 18096.0 | 17982.0 | -114.0 | -0.63% | OK |
| SF10 | j | default | q09 | 25376.0 | 25256.0 | -120.0 | -0.47% | OK |
| SF10 | j | default | q10 | 13276.0 | 11935.0 | -1341.0 | -10.10% | OK |
| SF10 | j | default | q11 | 2607.0 | 2552.0 | -55.0 | -2.11% | OK |
| SF10 | j | default | q12 | 7777.0 | 7525.0 | -252.0 | -3.24% | OK |
| SF10 | j | default | q13 | 9454.0 | 9568.0 | +114.0 | +1.21% | OK |
| SF10 | j | default | q14 | 6338.0 | 6552.0 | +214.0 | +3.38% | OK |
| SF10 | j | default | q15 | 6949.0 | 6880.0 | -69.0 | -0.99% | OK |
| SF10 | j | default | q16 | 4259.5 | 5156.0 | +896.5 | +21.05% | **> 15%** |
| SF10 | j | default | q17 | 33617.0 | 38725.0 | +5108.0 | +15.19% | **> 15%** |
| SF10 | j | default | q18 | 34627.0 | 34656.0 | +29.0 | +0.08% | OK |
| SF10 | j | default | q19 | 7353.0 | 8101.0 | +748.0 | +10.17% | OK |
| SF10 | j | default | q20 | 8275.0 | 7938.0 | -337.0 | -4.07% | OK |
| SF10 | j | default | q21 | 33648.0 | — | — | — | MISSING |
| SF10 | j | default | q22 | 5219.0 | 5413.0 | +194.0 | +3.72% | OK |

## How to Reproduce

```sh
# 1. Run the cloud benchmark on commit 87c04d5 (the commit used for both cloud runs)
git checkout 87c04d51735c56e2f211ce25b03ce85cd565b461
cargo build --release -p rdl-cli
./target/release/rdl bench all --profile cloud --seed 20261206

# 2. Switch to main (includes T22 compressed image-size backfill and T17 report generator)
git checkout main
cargo build --release -p rdl-cli

# 3. Backfill compressed download image sizes (backs up original summary.csv to summary.orig.csv)
./target/release/rdl bench backfill-image-sizes <results-dir>
./target/release/rdl bench backfill-image-sizes <rerun-dir>

# 4. Generate SVG charts, summary README, and reproducibility comparison
./target/release/rdl bench report <results-dir> --compare <rerun-dir> --output results
```

Pinned container image digests (`versions.lock`):

| Component | Image Reference |
| --- | --- |
| `arroyo` | `ghcr.io/arroyosystems/arroyo:0.16.0@sha256:e107387dd7520e199bde3c404c407a242512140b49104f02afb82ff0dcff353f` |
| `hive_metastore` | `apache/hive:3.1.3@sha256:d102ba29ad07e93c303894896203a80b903c0001d80221f1cb9fea92dcac06e4` |
| `lakekeeper` | `quay.io/lakekeeper/catalog:v0.15.1@sha256:22dcb6044c106a962c242b70051bd226bd50c9134c763121d8713c37fe9a70ec` |
| `minio` | `ghcr.io/zkidp/minio:RELEASE.2026-11-23T00-10-37Z@sha256:33c0bd052ced5ed23feb802e08c43dc241129ceeccec4182be87fdfb7cccfcf7` |
| `postgres` | `postgres:16@sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a` |
| `rdl_runtime` | `debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e` |
| `risingwave` | `risingwavelabs/risingwave:v3.1.2@sha256:7efe24b9006baf4b40cd9623557ebc1c344d3740b81f0b16dac7605aed082d38` |
| `rustfs` | `rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c` |
| `spark` | `apache/spark:4.1.4-scala2.13-java21-ubuntu@sha256:d7a09d9408dbae2a85f312d0768eacfe9f66727f56102c031f843e881bc44be5` |

## Known Limitations

- **Single-node only:** all services run on a single host with cgroup limits; distributed multi-node scaling and network shuffle across nodes are not covered.
- **Read-only analytical workload:** only the 22 TPC-H SQL queries are measured; concurrent multi-user workloads, streaming ingestion throughput, and compaction overhead are outside this benchmark.
- **Covered scales:** this report covers SF1, SF10 only; behavior at larger datasets (e.g. SF100+ or beyond host RAM page cache) may differ.
- **Host vs bridge networking:** R and M DataFusion worker containers use `--network host` while Spark in Stack J uses the Compose bridge network; both communicate over loopback/local virtual interfaces on the same host.
