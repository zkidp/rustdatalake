-- T34 RisingWave materialized views & W2 alert sink (CONTRACT.md §5, §6, §7.2).
-- State cleanup uses RisingWave temporal filters (`to_timestamp(...) + INTERVAL >= NOW()`),
-- which RisingWave compiles into watermark-cleaned StreamDynamicFilter operators that evict
-- expired state and emit DELETE retractions (causing Redis sinks to issue DEL).
-- Retention horizons match CONTRACT.md §5.3 / §6.2 / §7.1:
--   w1_bucket:             4200 s  (70 min; contract requires >= 60 min)
--   w1_day_merchants:    172800 s  (48 h;   contract requires >= today + yesterday)
--   w2_bucket:            90000 s  (25 h;   contract requires >= end of day + 1 h)
--   w2_day_counterparties: 172800 s (48 h;  contract requires >= end of day + 1 h)

CREATE MATERIALIZED VIEW IF NOT EXISTS w1_bucket AS
SELECT
    account_id,
    bucket_start,
    cnt,
    sum_cents,
    max_cents,
    small_cnt,
    last_event_time,
    last_city_id
FROM (
    SELECT
        account_id,
        event_time - event_time % 10000 AS bucket_start,
        COUNT(*)::BIGINT AS cnt,
        SUM(amount_cents)::BIGINT AS sum_cents,
        MAX(amount_cents)::BIGINT AS max_cents,
        (COUNT(*) FILTER (WHERE amount_cents <= 100))::BIGINT AS small_cnt,
        MAX(event_time)::BIGINT AS last_event_time,
        (ARRAY_AGG(city_id ORDER BY event_time DESC, txn_id DESC))[1]::BIGINT AS last_city_id
    FROM txn_src
    GROUP BY account_id, event_time - event_time % 10000
) t
WHERE to_timestamp(bucket_start / 1000) + INTERVAL '4200 seconds' >= NOW();

CREATE MATERIALIZED VIEW IF NOT EXISTS w1_day_merchants AS
SELECT
    account_id,
    day,
    distinct_merchants
FROM (
    SELECT
        account_id,
        event_time - event_time % 86400000 AS day,
        COUNT(DISTINCT merchant_id)::BIGINT AS distinct_merchants
    FROM txn_src
    GROUP BY account_id, event_time - event_time % 86400000
) t
WHERE to_timestamp(day / 1000) + INTERVAL '172800 seconds' >= NOW();

CREATE MATERIALIZED VIEW IF NOT EXISTS w2_bucket AS
SELECT
    account_id,
    hour_start,
    out_cnt,
    out_cents,
    in_cnt,
    in_cents
FROM (
    SELECT
        account_id,
        event_time - event_time % 3600000 AS hour_start,
        (COUNT(*) FILTER (WHERE dir = 0))::BIGINT AS out_cnt,
        (COALESCE(SUM(amount_cents) FILTER (WHERE dir = 0), 0))::BIGINT AS out_cents,
        (COUNT(*) FILTER (WHERE dir = 1))::BIGINT AS in_cnt,
        (COALESCE(SUM(amount_cents) FILTER (WHERE dir = 1), 0))::BIGINT AS in_cents
    FROM (
        SELECT from_account AS account_id, event_time, amount_cents, 0 AS dir FROM transfer_src
        UNION ALL
        SELECT to_account AS account_id, event_time, amount_cents, 1 AS dir FROM transfer_src
    ) legs
    GROUP BY account_id, event_time - event_time % 3600000
) t
WHERE to_timestamp(hour_start / 1000) + INTERVAL '90000 seconds' >= NOW();

CREATE MATERIALIZED VIEW IF NOT EXISTS w2_day_counterparties AS
SELECT
    account_id,
    day,
    distinct_senders,
    distinct_receivers
FROM (
    SELECT
        account_id,
        event_time - event_time % 86400000 AS day,
        (COUNT(DISTINCT sender_id))::BIGINT AS distinct_senders,
        (COUNT(DISTINCT receiver_id))::BIGINT AS distinct_receivers
    FROM (
        SELECT
            from_account AS account_id,
            event_time,
            NULL::BIGINT AS sender_id,
            to_account AS receiver_id
        FROM transfer_src
        UNION ALL
        SELECT
            to_account AS account_id,
            event_time,
            from_account AS sender_id,
            NULL::BIGINT AS receiver_id
        FROM transfer_src
    ) legs
    GROUP BY account_id, event_time - event_time % 86400000
) t
WHERE to_timestamp(day / 1000) + INTERVAL '172800 seconds' >= NOW();

-- W2 alerts (CONTRACT.md §6.3): fire immediately on the first transfer in offset order that
-- satisfies each rule, exactly once per (account_id, day, rule).
-- 1. Running w2_alerts at streaming_parallelism = 1 preserves barrier-aligned FIFO ordering
--    from the single-partition transfer source across barriers.
-- 2. Within a single barrier, Stage 1's StreamGroupTopN (deduping counterparties) may iterate
--    its dirty-group hash table in non-offset order and split output across 256-row chunks,
--    causing Stage 2 to momentarily emit a higher-offset trigger and then retract/replace it
--    within the same barrier (observed on IBM AML HI-Small bursts).
-- 3. Wrapping the UNION ALL in an outer GROUP BY (account_id, day, rule) places a
--    barrier-flushed StreamHashAgg ahead of w2_alerts_sink, coalescing all intra-barrier
--    insert/delete/insert churn into a single final INSERT per alert key per barrier.
SET streaming_parallelism = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS w2_alerts AS
WITH fan_in_first AS (
    SELECT to_account, day, from_account, kafka_offset_num, event_time, transfer_id
    FROM (
        SELECT
            to_account,
            event_time - event_time % 86400000 AS day,
            from_account,
            kafka_offset::BIGINT AS kafka_offset_num,
            event_time,
            transfer_id,
            ROW_NUMBER() OVER (
                PARTITION BY to_account, event_time - event_time % 86400000, from_account
                ORDER BY kafka_offset::BIGINT ASC
            ) AS first_rn
        FROM transfer_src
    ) t
    WHERE first_rn = 1
),
fan_in_alerts AS (
    SELECT
        to_account AS account_id,
        day,
        'fan_in'::VARCHAR AS rule,
        event_time AS trigger_event_time,
        transfer_id AS trigger_transfer_id
    FROM (
        SELECT
            to_account,
            day,
            event_time,
            transfer_id,
            ROW_NUMBER() OVER (
                PARTITION BY to_account, day
                ORDER BY kafka_offset_num ASC
            ) AS sender_rn
        FROM fan_in_first
    ) t
    WHERE sender_rn = :fan_in
),
fan_out_first AS (
    SELECT from_account, day, to_account, kafka_offset_num, event_time, transfer_id
    FROM (
        SELECT
            from_account,
            event_time - event_time % 86400000 AS day,
            to_account,
            kafka_offset::BIGINT AS kafka_offset_num,
            event_time,
            transfer_id,
            ROW_NUMBER() OVER (
                PARTITION BY from_account, event_time - event_time % 86400000, to_account
                ORDER BY kafka_offset::BIGINT ASC
            ) AS first_rn
        FROM transfer_src
    ) t
    WHERE first_rn = 1
),
fan_out_alerts AS (
    SELECT
        from_account AS account_id,
        day,
        'fan_out'::VARCHAR AS rule,
        event_time AS trigger_event_time,
        transfer_id AS trigger_transfer_id
    FROM (
        SELECT
            from_account,
            day,
            event_time,
            transfer_id,
            ROW_NUMBER() OVER (
                PARTITION BY from_account, day
                ORDER BY kafka_offset_num ASC
            ) AS receiver_rn
        FROM fan_out_first
    ) t
    WHERE receiver_rn = :fan_out
),
structuring_alerts AS (
    SELECT
        from_account AS account_id,
        day,
        'structuring'::VARCHAR AS rule,
        event_time AS trigger_event_time,
        transfer_id AS trigger_transfer_id
    FROM (
        SELECT
            from_account,
            event_time - event_time % 86400000 AS day,
            event_time,
            transfer_id,
            ROW_NUMBER() OVER (
                PARTITION BY from_account, event_time - event_time % 86400000
                ORDER BY kafka_offset::BIGINT ASC
            ) AS cnt_rn
        FROM transfer_src
        WHERE amount_cents >= :structuring_min AND amount_cents < :structuring_max
    ) t
    WHERE cnt_rn = :structuring_cnt
),
raw_alerts AS (
    SELECT account_id, day, rule, trigger_event_time, trigger_transfer_id FROM fan_in_alerts
    UNION ALL
    SELECT account_id, day, rule, trigger_event_time, trigger_transfer_id FROM fan_out_alerts
    UNION ALL
    SELECT account_id, day, rule, trigger_event_time, trigger_transfer_id FROM structuring_alerts
)
SELECT
    account_id,
    day,
    rule,
    MIN(trigger_event_time)::BIGINT AS trigger_event_time,
    MIN(trigger_transfer_id)::BIGINT AS trigger_transfer_id
FROM raw_alerts
GROUP BY account_id, day, rule;

CREATE SINK IF NOT EXISTS w2_alerts_sink AS
SELECT
    account_id::VARCHAR AS alert_key,
    account_id,
    day,
    rule,
    trigger_event_time,
    trigger_transfer_id
FROM w2_alerts
WITH (
    connector = 'kafka',
    topic = 'alerts',
    properties.bootstrap.server = :'broker',
    primary_key = 'alert_key'
) FORMAT PLAIN ENCODE JSON (
    force_append_only = 'true'
) KEY ENCODE TEXT;

SET streaming_parallelism = DEFAULT;
