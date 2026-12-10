-- T34 RisingWave Kafka sources (CONTRACT.md §2, §3, §4).
-- Shared across W1 and W2; all topics are single-partition and read from earliest offset.
-- 2-second event-time watermark matches CONTRACT.md §4.2 (lateness = 2000 ms).
-- All integer columns are BIGINT so Sparkov account_id (> 2^53) never passes through float64.

CREATE SOURCE IF NOT EXISTS txn_src (
    txn_id BIGINT,
    event_time BIGINT,
    account_id BIGINT,
    merchant_id BIGINT,
    category VARCHAR,
    amount_cents BIGINT,
    city_id BIGINT,
    device_id BIGINT,
    channel VARCHAR,
    WATERMARK FOR event_time AS event_time - 2000
) WITH (
    connector = 'kafka',
    topic = 'txn',
    properties.bootstrap.server = :'broker',
    scan.startup.mode = 'earliest'
) FORMAT PLAIN ENCODE JSON;

CREATE SOURCE IF NOT EXISTS decisions_src (
    txn_id BIGINT,
    event_time BIGINT,
    account_id BIGINT,
    decision VARCHAR,
    rules VARCHAR[],
    score DOUBLE PRECISION,
    decided_at BIGINT
) WITH (
    connector = 'kafka',
    topic = 'decisions',
    properties.bootstrap.server = :'broker',
    scan.startup.mode = 'earliest'
) FORMAT PLAIN ENCODE JSON;

CREATE SOURCE IF NOT EXISTS transfer_src (
    transfer_id BIGINT,
    event_time BIGINT,
    from_account BIGINT,
    to_account BIGINT,
    from_bank BIGINT,
    to_bank BIGINT,
    amount_cents BIGINT,
    currency VARCHAR,
    payment_format VARCHAR,
    WATERMARK FOR event_time AS event_time - 2000
) INCLUDE offset AS kafka_offset
WITH (
    connector = 'kafka',
    topic = 'transfer',
    properties.bootstrap.server = :'broker',
    scan.startup.mode = 'earliest'
) FORMAT PLAIN ENCODE JSON;
