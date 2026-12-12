# `risingwavelabs/risingwave`：银行反欺诈与反洗钱基准对比（Discussions → Show and tell）

- **状态：** 草稿就绪（讨论帖，不是 issue）。由开发者审阅后用自己的账号发到 <https://github.com/risingwavelabs/risingwave/discussions> 的 **Show and tell** 分类。
- **来源任务：** T37（[报告](../reports/T37.md)、[结果](../../results/fraud/README.md)）。
- **为什么发讨论帖而不是 issue：** RisingWave 比 Flink 慢、用 CPU 多，主要来自状态存在对象存储上这一架构选择，不是缺陷。这里分享数据并请官方解读和给出建议。能确定的缺陷另起 issue（见 [risingwave-storage-memory-config-ignored.md](risingwave-storage-memory-config-ignored.md)）。
- **查重（2026-12-13）：** 在 issues 和 Discussions 中搜索 “fraud”、“benchmark flink”、“point lookup”、“serving latency”，没有同类对比帖。相关的 issue 有 [#25914](https://github.com/risingwavelabs/risingwave/issues/25914)（物化视图服务延迟指标）、[#17479](https://github.com/risingwavelabs/risingwave/issues/17479)（块缓存尾延迟），帖子里提到即可。
- **发布前开发者要确认：**
  1. 帖子会公开 rustdatalake 仓库链接；
  2. 正文不写个人经历，只写“银行类场景”；
  3. 发布后在 `docs/upstream/README.md` 跟踪表第 19 条填上链接。

---

## Title

Real-time fraud & AML benchmark: RisingWave v3.1.2 vs Flink 2.3 vs Spark 4.1 on a 2-core budget — results and questions

## Body

Hi RisingWave team,

We have been building an open-source, JVM-free lakehouse starter ([rustdatalake](https://github.com/zkidp/rustdatalake)) and chose RisingWave as its streaming engine: SQL-first pipelines, state in object storage, a Postgres endpoint for serving and native Iceberg sinks make it a natural fit.

In banking, the two workloads that most obviously need stream processing are **card fraud detection** (a synchronous decision before a payment is approved) and **anti-money-laundering (AML) monitoring** (asynchronous alerts on transfer patterns). Most banks that run these in production today use Flink, so for RisingWave to be considered there it has to be compared against that incumbent on the same workloads. We built such a comparison with exact correctness checks. We would like to share the results and ask for your reading of them, especially where RisingWave fell behind.

### Workloads

- **W1, card fraud (synchronous):** card transactions go to Redpanda. The engine maintains per-account features in 10-second buckets plus a per-day distinct-merchant count. A decision service reads those features for every transaction and must answer before the payment proceeds.
  - Targets: decision p99 ≤ 100 ms; feature freshness p99 ≤ 2 s (measured with probe transactions).
- **W2, AML (asynchronous):** the engine maintains per-account transfer buckets and raises fan-in, fan-out and structuring alerts.
  - Target: alert latency p99 ≤ 10 s.
- **Rate tiers:** each tier is 300 s warm-up plus 600 s of measurement at a fixed rate, stepping 500 → 1000 → 2000 → 5000 → 10000 events/s until a tier fails.
- **When a tier counts as sustainable:** it must meet the targets above, and all engine output must **exactly match a reference implementation** after the load stops (W1 also re-checks 10,000 sampled decisions offline).
- **Correctness:** every tier we report as sustainable matched exactly.

Contract and SQL: [`bench/fraud/CONTRACT.md`](https://github.com/zkidp/rustdatalake/blob/main/bench/fraud/CONTRACT.md), [RisingWave SQL](https://github.com/zkidp/rustdatalake/tree/main/bench/fraud/r) (sources, 5 materialized views, Redis and Iceberg sinks).

### Setup

- **Machine:** 8 vCPU cloud VM (AMD EPYC 7B13, 4 physical cores × 2 threads), 32 GB RAM, Ubuntu 26.04, Docker 29, cgroup v2.
- **CPU pinning:** the system under test is pinned to **2 physical cores (4 vCPU)**; the load generator and decision service run on the other 2.
- **Memory caps:**
  - RisingWave stack: 6,144 MiB in total, of which 4,096 MiB is RisingWave (meta 320m, compute 2,176m, frontend 448m, compactor 1,152m) and the rest is Postgres, an S3-compatible object store, the Iceberg catalog and an Iceberg compactor;
  - Flink and Spark stacks: 5,888 MiB each.
  - None of these totals includes the message queue or Redis.
- **Versions:** RisingWave v3.1.2 (Hummock on an S3-compatible object store, RustFS 1.0.7); Flink 2.3.1 with the RocksDB state backend; Spark 4.1.4 Structured Streaming with the RocksDB state store.
- **Topics:** single-partition, identical for all engines; the contract needs a total order by offset.
- **RisingWave groups:**
  - `r-redis`: features are pushed to Redis through the Redis sink. This has the same shape as the Flink and Spark groups.
  - `r-direct`: the decision service queries the materialized views directly over the Postgres protocol, so the stack has one component fewer.
- **RisingWave settings:**
  - "tuned": `barrier_interval_ms = 250`, `checkpoint_frequency = 4`, streaming parallelism 4, block cache / meta cache / shared buffer 384 / 192 / 192 MiB;
  - "default": out-of-the-box settings.
  - The tuned values were chosen by calibration on this machine.

### Results (highest sustainable rate)

| Group | W1 fraud (tx/s) | What stopped it | W2 AML (events/s) | What stopped it |
|---|---:|---|---:|---|
| Flink tuned (RocksDB) | **2000** | @5000: p99 251 ms | **5000** | @10000: backlog |
| Flink default | 1000 | @2000: mismatch after restarts | 500 | @1000: mismatch after restarts |
| Spark tuned (RocksDB) | 1000 | @2000: freshness p99 2.12 s | **5000** | @10000: backlog |
| Spark default | < 500 | @500: freshness | < 500 | @500: alert p99 32 s |
| **RisingWave tuned + Redis sink** | **500** | @1000: freshness p99 2.11 s | **1000** | @2000: backlog |
| RisingWave tuned, direct PG lookup | < 500 | @500: decision p99 2.17 s | 1000 | @2000: backlog |
| RisingWave default, direct PG lookup | < 500 | @500: overload | 500 | @1000: backlog |

**At the same load (1000 events/s, measurement window):**

| | RisingWave + Redis | Flink tuned | Spark tuned |
|---|---:|---:|---:|
| W1 feature freshness p99 | 2,114 ms | 33 ms | 1,606 ms |
| W1 bursts missed because features were stale (of 695) | 27 | 0 | 50 |
| W2 alert latency p99 | 5.6–5.7 s | 0.36–0.56 s | 1.7–1.8 s |
| W1 CPU, engine / whole stack (cores) | 2.61 / 3.41 | 0.89 / 1.54 | 3.11 / 3.59 |
| W1 memory, whole stack median | 3.1 GiB | 4.5 GiB | 4.6 GiB |

**Where RisingWave did well:**
- **Footprint:**
  - Idle memory of the whole stack: 0.7–0.8 GiB, against 2.1–2.6 GiB for Flink and 1.6–2.0 GiB for Spark. RisingWave itself uses about 0.2 GiB of that.
  - Cold start: 37–43 s, against 58–60 s for Flink and 36–37 s for Spark.
  - Memory under load is about 30% lower than Flink.
- **Development:**
  - The whole pipeline is about 390 lines of SQL (sources, views and sinks); there are no jobs to compile or deploy.
  - Serving and the Iceberg landing come with the engine; the Iceberg landing matched the source row for row.
- **Correctness:** at every tier where RisingWave kept up, the results matched the reference exactly.

**Where it fell behind:**
- **CPU:** for the same event rate, RisingWave uses about 3× the engine CPU of Flink (about 2.2× for the whole stack).
- **Freshness:** about 60× worse than Flink.
- On this core budget, that is the difference between meeting and missing the 2 s freshness target for synchronous fraud decisions.
- With default settings, RisingWave did not sustain W1 at 500/s, whereas Flink's default sustained 1000/s.

### What we already ruled out

- **State cache size.** With the block cache raised from 384 MiB to 640 MiB and to 1,792 MiB (container raised to 3,328 MiB):
  - reads from the object store dropped by 88% (20.3 GiB → 2.4 GiB over a W2 2000 run);
  - the block cache miss rate was already below 1.2%;
  - but W2 at 2000/s still built up a backlog, and W1 1000 freshness did not improve (p99 2.33 s).
  - We checked the compute logs to make sure the cache settings were not silently dropped (see the issue we will file separately on that).
- **Object store memory.**
  - With `checkpoint_frequency = 1`, our object store was OOM-killed at 768 MiB.
  - Moving memory within the same 6,144 MiB budget (object store 1,152 MiB; Iceberg catalog and compactor reduced) fixed it. RisingWave + Redis then sustained W1 1000 with freshness p99 **392 ms**, which is better than Spark and within target.
  - W2 at 2000/s still built up a backlog.
  - So part of the W1 gap was our object store, not RisingWave. We report it here because a Hummock deployment on a small object store will likely hit the same thing.

### Questions

1. **CPU cost per event.** Is about 2.6 compute cores per 1,000 events/s expected for this kind of pipeline (10 s bucket aggregates, a per-day distinct count, 4 Redis sinks, 2 Iceberg sinks)? Which metrics or profiling should we capture to see where the CPU goes: executors, barrier alignment or Hummock uploads?
2. **Small deployments.** What would you recommend for sub-second freshness on a 2–4 core deployment? In particular, what are the trade-offs between `barrier_interval_ms`, `checkpoint_frequency` and object store load at this size?
3. **Serving under ingest load.** With direct Postgres lookups against the materialized views, decision p99 reached 2.17 s at 500 lookups/s while ingest was running and the engine used about 3.3 of 4 vCPU. Is a dedicated serving node the intended deployment for this, or is an external cache such as Redis the recommended pattern for synchronous decisions?
4. **Single-partition sources.** Our contract uses single-partition topics so that offset order is a total order. Does that cap RisingWave's useful parallelism more than it caps Flink's (both read one partition)? If so, how would you model per-account ordering instead?
5. **Rerun offer.** If you suggest a configuration, we are happy to rerun it under the same harness and publish the results next to the ones above.

All raw outputs are archived (manifests, HdrHistogram logs, cgroup samples). The full report (in Chinese) with every tier is at [`docs/reports/T37.md`](https://github.com/zkidp/rustdatalake/blob/main/docs/reports/T37.md); charts and CSVs are at [`results/fraud/`](https://github.com/zkidp/rustdatalake/tree/main/results/fraud).

Thanks for building RisingWave. We would like to be able to recommend it for these workloads, and your input would help.
