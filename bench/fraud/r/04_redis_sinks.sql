-- T34 Redis sinks for the `r-redis` group (CONTRACT.md §7.1).
-- Each row is stored under a plain string key (`KEY ENCODE TEXT`) with a JSON object value
-- (`FORMAT UPSERT ENCODE JSON`). Expiration is driven by the upstream temporal filters on each
-- materialized view, which emit DELETE retractions that the Redis sink translates to DEL.

CREATE SINK IF NOT EXISTS w1_bucket_redis_sink AS
SELECT
    'w1:' || account_id::VARCHAR || ':' || bucket_start::VARCHAR AS redis_key,
    account_id,
    bucket_start,
    cnt,
    sum_cents,
    max_cents,
    small_cnt,
    last_event_time,
    last_city_id
FROM w1_bucket
WITH (
    connector = 'redis',
    primary_key = 'redis_key',
    redis.url = 'redis://redis:6379/'
) FORMAT UPSERT ENCODE JSON KEY ENCODE TEXT;

CREATE SINK IF NOT EXISTS w1_day_merchants_redis_sink AS
SELECT
    'w1d:' || account_id::VARCHAR || ':' || day::VARCHAR AS redis_key,
    account_id,
    day,
    distinct_merchants
FROM w1_day_merchants
WITH (
    connector = 'redis',
    primary_key = 'redis_key',
    redis.url = 'redis://redis:6379/'
) FORMAT UPSERT ENCODE JSON KEY ENCODE TEXT;

CREATE SINK IF NOT EXISTS w2_bucket_redis_sink AS
SELECT
    'w2:' || account_id::VARCHAR || ':' || hour_start::VARCHAR AS redis_key,
    account_id,
    hour_start,
    out_cnt,
    out_cents,
    in_cnt,
    in_cents
FROM w2_bucket
WITH (
    connector = 'redis',
    primary_key = 'redis_key',
    redis.url = 'redis://redis:6379/'
) FORMAT UPSERT ENCODE JSON KEY ENCODE TEXT;

CREATE SINK IF NOT EXISTS w2_day_counterparties_redis_sink AS
SELECT
    'w2d:' || account_id::VARCHAR || ':' || day::VARCHAR AS redis_key,
    account_id,
    day,
    distinct_senders,
    distinct_receivers
FROM w2_day_counterparties
WITH (
    connector = 'redis',
    primary_key = 'redis_key',
    redis.url = 'redis://redis:6379/'
) FORMAT UPSERT ENCODE JSON KEY ENCODE TEXT;
