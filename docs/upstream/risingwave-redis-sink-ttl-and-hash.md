# RisingWave Redis sink：缺少 per-key TTL 与 HASH 值类型（T33）

- **来源任务：** T33（实时反欺诈基准公共部分，特征契约设计）
- **上游仓库：** `risingwavelabs/risingwave`
- **查重（2026-12-10）：**
  - TTL：已有开放 issue [risingwavelabs/risingwave#27037](https://github.com/risingwavelabs/risingwave/issues/27037)（"Redis sink: native per-key TTL / expiration support"），本稿第 1 部分起草为该 issue 的**评论**，补充我们的场景。
  - HASH 值类型：`gh search issues/prs --repo risingwavelabs/risingwave "redis sink"` 未发现相同 issue 或 PR，本稿第 2 部分起草为**新 issue**。
  - 核对源码：`main`（`cf554bd1`）的 `src/connector/src/sink/redis.rs` 中 `redis_value_type` 只接受 `string`、`geospatial`、`pubsub`、`stream`，写字符串用不带 `EX`/`PX` 的 `SET`，撤回时发 `DEL`。
- **状态：** 已提交（2026-12-10）：[#27037 评论](https://github.com/risingwavelabs/risingwave/issues/27037#issuecomment-7567729222)、新 issue [risingwave#28364](https://github.com/risingwavelabs/risingwave/issues/28364)。
- **本项目的处理：** 开发者 2026-12-09 决定把 Redis 特征存储格式从“哈希 + TTL”改为“字符串键 + JSON 值”，RisingWave 侧用时间过滤产生撤回、由 sink 发 `DEL` 实现过期（见 `bench/fraud/CONTRACT.md` §7.1）。本稿只是反馈，不阻塞任何任务。

---

## 第 1 部分：对 #27037 的评论草稿（英文）

> We hit the same limitation while building a fraud-detection feature benchmark that compares RisingWave with Spark Structured Streaming and Flink, all writing per-account 10-second bucket aggregates to Redis for an online decision service.
>
> **Use case.** The decision service reads the last 360 buckets of an account (one `MGET`) on every card transaction. Spark (`foreachBatch`) and Flink (custom sink) write each bucket with `SET key value EX 4200`, so Redis memory is bounded independently of engine state. With the RisingWave Redis sink the only way to bound memory is to keep a temporal filter in the MV (`WHERE bucket_start > now() - INTERVAL '70 minutes'`) so that retractions turn into `DEL`. That works for us, but it:
>
> - ties Redis retention to streaming-state retention (we must keep 70 minutes of state in RisingWave only to delete keys on time);
> - makes `force_append_only` unusable for this pattern (keys would never expire);
> - costs an extra retraction + `DEL` per expired key instead of letting Redis expire it.
>
> **Request.** A sink option such as `redis.expire_seconds = '4200'` (applied as `SET … EX n`, or `EXPIRE` after `HSET` if hashes are supported) would let RisingWave match the other engines exactly. Ideally it also works with `force_append_only = 'true'`, so users can drop the temporal filter when they only need time-based expiry.
>
> Environment: RisingWave v3.1.2 (`risingwavelabs/risingwave:v3.1.2@sha256:7efe24b9…`), Redis 8.8.6, Linux x86_64 (GCP n2-standard-4). Source checked on `main` at `cf554bd1`: `src/connector/src/sink/redis.rs` builds a plain `SET` for `redis_value_type = 'string'`.

## 第 2 部分：新 issue 草稿（英文）

**Title:** Redis sink: support writing rows as Redis hashes (`HSET`)

**Summary.** The Redis sink can only store a row as a string (JSON or a template), a GEO member, a pub/sub message or a stream entry. Many serving layers (feature stores, caches shared with Spark/Flink jobs) store one row per key as a Redis **hash**, so RisingWave cannot be a drop-in writer for them, and clients cannot `HGET` a single field.

**Environment.** RisingWave v3.1.2; `main` at `cf554bd1`; Redis 8.x; Linux x86_64.

**Minimal reproduction.**

```sql
CREATE TABLE t (k BIGINT PRIMARY KEY, a BIGINT, b BIGINT);
CREATE SINK s FROM t WITH (
  connector = 'redis',
  redis.url = 'redis://127.0.0.1:6379',
  primary_key = 'k',
  redis_value_type = 'hset'          -- rejected
) FORMAT UPSERT ENCODE TEMPLATE (key_format = 'row:{k}');
```

**Expected.** Each upsert becomes `HSET row:<k> a <a> b <b>` (optionally followed by `EXPIRE`, see #27037); a delete becomes `DEL row:<k>`.

**Actual.** Validation fails: "`redis_value_type` must be set to `string` or `geospatial` or `pubsub` or `stream`" (`src/connector/src/sink/redis.rs`, value-type validation in `RedisConfig` / `validate()`), and the writer only emits `SET`, `GEOADD`, `PUBLISH`, `XADD`.

**Suggested fix.** Add `redis_value_type = 'hset'` for `FORMAT UPSERT`/`PLAIN` with `ENCODE TEMPLATE` (or `JSON`): the key comes from `key_format`, and each non-key column (or a configurable column list) becomes a hash field written with its text encoding. Deletes map to `DEL`. The pipeline writer already batches commands, so `HSET` fits the existing `RedisPipe` path.
