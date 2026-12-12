# RisingWave：写入已有分区表的 Iceberg upsert sink 丢失跨分区更新（草稿）

- **上游仓库：** `risingwavelabs/risingwave`
- **来源任务：** T46（`docs/reports/T46.md`）
- **状态：** 草稿就绪，未发布；开发者审阅后提交
- **查重（2026-12-12）：** `gh search issues` 搜 "iceberg partition"、"iceberg upsert"、"iceberg sink duplicate" 等，没有相同问题。相关但不同：[#18185](https://github.com/risingwavelabs/risingwave/issues/18185)（同一条预算分区并按分区 shuffle 的路径，PR #14710 引入；触发条件是分区规格变更），[#23595](https://github.com/risingwavelabs/risingwave/issues/23595)（HashDataDispatcher 处理跨 chunk 的 U-/U+，已关闭）。v3.1.2 是最新发布版本。
- **未完成：** 纯 SQL 的最小复现没有复现出来（见“最小复现”），提交前最好再缩小一次。

---

## Title

Iceberg upsert sink into an existing partitioned table keeps the old row and loses the new one when an update moves the row to another partition

## Summary

An upsert Iceberg sink writing into an **existing** identity-partitioned table (no `create_table_if_not_exists`) sometimes applies an update that changes the partition column wrongly: the lake keeps the **old** version of the row in its old partition, and the **new** version is gone. Row counts stay right and there are no duplicate keys, so the corruption is silent. It affects both `merge-on-read` and `copy-on-write`. In our run about 20 % of cross-partition updates were affected (233 of 1,192 keys). All other changes (in-partition updates, deletes, re-inserts, duplicate and out-of-order events) were correct.

Adding `create_table_if_not_exists = 'true'` to the same sink (the table still exists, nothing is recreated) makes the result correct in every run we tried.

## Environment

- RisingWave v3.1.2 (`risingwavelabs/risingwave:v3.1.2@sha256:7efe24b9006baf4b40cd9623557ebc1c344d3740b81f0b16dac7605aed082d38`), 1 compute node, `RW_PARALLELISM=2`, a `dedicated_iceberg` compactor node for copy-on-write
- Iceberg REST catalog: Lakekeeper (any REST catalog should do); S3-compatible object store
- Source: Kafka (Redpanda v26.3.2), 8 partitions, JSON
- Readers used to check: Spark 4.1.4 + Iceberg 1.12.0, and DataFusion 54 + iceberg-rust 0.11 (same wrong rows from both)
- Platform: GCP n2-standard-4 (4 vCPU, 16 GB), Ubuntu 26.10, Docker 29

## Reproduction (what fails reliably)

1. Create a format-v2 table partitioned by `identity(delivery_date)` outside the sink, e.g. via the REST API or Spark:
   columns `order_id bigint, item_no int, ..., delivery_date date, ..., change_seq bigint`.
2. Change log in Kafka; each key gets an insert (`change_seq = 1`, date D) and, a few seconds later, an update to another date (`change_seq = 2`, date D'). 200,000 keys, about 1 % of them moved.
3. Latest state per key, then the sink:

```sql
CREATE SOURCE src (order_id BIGINT, item_no INT, op VARCHAR, change_seq BIGINT,
  delivery_date DATE /* , other columns */)
WITH (connector = 'kafka', topic = 'erp.online_order_item',
      properties.bootstrap.server = 'redpanda:29092', scan.startup.mode = 'earliest')
FORMAT PLAIN ENCODE JSON;

CREATE MATERIALIZED VIEW latest AS
SELECT * FROM (
  SELECT order_id, item_no, op, change_seq, delivery_date,
         row_number() OVER (PARTITION BY order_id, item_no ORDER BY change_seq DESC) AS rn
  FROM src) t
WHERE rn = 1;

CREATE MATERIALIZED VIEW live AS
SELECT order_id, item_no, delivery_date, change_seq FROM latest WHERE op <> 'D';

CREATE SINK s FROM live WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'order_id,item_no',
  write_mode = 'merge-on-read',            -- 'copy-on-write' fails the same way
  catalog.type = 'rest', catalog.uri = 'http://lakekeeper:8181/catalog',
  warehouse.path = 'lake', database.name = 'erp_probe', table.name = 'online_order_item_mor',
  s3.endpoint = 'http://rustfs:9000', s3.region = 'us-east-1', s3.path.style.access = 'true',
  vended_credentials = 'true', commit_checkpoint_interval = 10, enable_compaction = 'false');
```

4. Compare `SELECT delivery_date, count(*), sum(change_seq) FROM live GROUP BY 1` in RisingWave with the same query on the Iceberg table in Spark.

The generator is `crates/rdl-cli/tests/it_erp_probe.rs` in rustdatalake (fixed seed; `RDL_IT_ERP_ROWS=200000`).

### Variations we ran on one stack, replaying the same topic

| Run | Table | Sink options | Result |
| --- | --- | --- | --- |
| probe MoR, probe CoW | pre-created (iceberg-rust) | as above | **wrong** (233 / 142 rows) |
| p7, p8 | pre-created (REST), partition field named `delivery_date` / `_p_delivery_date` | as above | **wrong** |
| p10 | pre-created | + `partition_by = 'delivery_date'` | **wrong** |
| p11, p12 | pre-created; p12 with `decimal(38,10)` instead of `decimal(18,2)` | as above | **wrong** |
| p13 | pre-created (same as p12 schema) | + `create_table_if_not_exists = 'true'`, `partition_by` | correct |
| p4, p5 (MoR + CoW) | created by the sink | `create_table_if_not_exists = 'true'`, `partition_by` | correct |
| p1b, p2b | created by the sink, sink directly on the dedup query, parallelism 1 and 2 | same | correct |

Every sink logged `pk_specified_and_matched: true`, so the sink executor's per-epoch reorder buffer is not used.

### Minimal reproduction attempt (does NOT fail)

The same shape with an append-only RisingWave table instead of Kafka (insert 20,000 keys, `FLUSH`, insert `seq = 2` rows that move every key to the next date, `FLUSH`) into an existing partitioned table gave correct results, although `EXPLAIN` shows the same partition shuffle:

```
StreamSink { type: upsert, columns: [id, seq, d], downstream_pk: [mr_latest.id] }
└─StreamExchange { dist: HashShard($expr1) }
  └─StreamProject { exprs: [mr_latest.id, mr_latest.seq, mr_latest.d, Row(mr_latest.d) as $expr1] }
    └─StreamTableScan { table: mr_latest, columns: [id, seq, d] }
```

So the shuffle is necessary but not sufficient; chunk boundaries or timing from the Kafka source seem to matter.

## Expected behaviour

The Iceberg table equals the `live` view: one row per key, the version with the highest `change_seq`, in its current partition.

## Actual behaviour

For the affected keys the table has the `change_seq = 1` row in the **old** partition and no row in the new one. Example (Spark, `_file` / `_pos` of the surviving row):

```
order_id item_no delivery_date change_seq   _file
1000021  1       2026-12-04    1            .../delivery_date=2026-12-04/16-00002-....parquet  (RisingWave live view: 2026-12-01, change_seq 2)
1000321  3       2026-12-02    1            .../delivery_date=2026-12-02/16-00000-....parquet  (live view: 2026-12-04, 2)
```

The first commit of the table added 217,895 rows and 19,720 position deletes and no equality deletes, i.e. most inserts and their updates were in the same commit and resolved in memory by the delta writer.

## Evidence that points at the partition shuffle

- With the shuffle, sink actor 16 wrote dates 12-01, 12-02 and 12-04 and actor 17 only 12-03 (data file name prefixes). **12-03 was the only date whose counts were right**, and no affected key moved to or from 12-03. Moves between dates owned by different actors were all correct; only moves inside one actor's set of dates failed.
- With `create_table_if_not_exists = 'true'`, `get_partition_compute_info_for_iceberg` returns `None` (no partition column, input sharded by stream key) and every actor writes every date; results are correct.

## Suspected cause

The shuffle from PR #14710 (`src/frontend/src/handler/create_sink.rs`, `get_partition_compute_info_for_iceberg`, and `StreamSink::derive_iceberg_sink_distribution` in `src/frontend/src/optimizer/plan_node/stream_sink.rs`) distributes the sink input by the partition value instead of the primary key. When the `U-` (old partition) and `U+` (new partition) of one key hash to the same sink actor, the pair reaches the writer in a form where the delete is applied in the **new** partition after the insert (position delete of the new row) and the old row is never deleted. When they hash to different actors the dispatcher splits them into a plain delete and insert, which is handled correctly. We have not found the exact line; candidates are the update-pair handling in the hash dispatcher with the extra partition column, and the chunk compaction in the log reader (`should_compact_in_log_reader`) combined with the per-partition `DeltaWriter`s (`risingwavelabs/iceberg-rust` rev `0110c194`, `writer/delta_writer/writer.rs`, `writer/task_writer.rs`).

## Suggested fix

For upsert sinks, do not shuffle by the precomputed partition value (shard by the downstream primary key, as already done for `enable_pk_index`), or make sure an update whose partition changes is always emitted as delete-with-old-row followed by insert-with-new-row. Until then, documenting `create_table_if_not_exists = 'true'` as the safe option for upsert sinks into existing partitioned tables would help.
