-- T34 `r-direct-tuned` single-vnode covering index for W1 window range lookups.
-- RisingWave v3.1.2 derives w1_bucket's distribution key from its full GROUP BY key
-- (account_id, bucket_start), causing `WHERE account_id = $1 AND bucket_start BETWEEN $2 AND $3`
-- to fan out across all vnodes. RisingWave's IndexSelectionRule also ignores a secondary index
-- with narrower distribution key (account_id) because it ties on order-key cost (see
-- docs/upstream/risingwave-index-selection-distribution-key.md).
-- Renaming the MV and exposing a view over the single-vnode covering index routes the
-- contract's prepared range query to 1 vnode (~4x lower single-query latency, ~11x higher QPS).

ALTER MATERIALIZED VIEW w1_bucket RENAME TO w1_bucket_mv;

CREATE INDEX IF NOT EXISTS w1_bucket_idx ON w1_bucket_mv (account_id)
    INCLUDE (bucket_start, cnt, sum_cents, max_cents, small_cnt, last_event_time, last_city_id);

CREATE VIEW w1_bucket AS
SELECT
    account_id,
    bucket_start,
    cnt,
    sum_cents,
    max_cents,
    small_cnt,
    last_event_time,
    last_city_id
FROM w1_bucket_idx;
