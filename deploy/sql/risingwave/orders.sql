-- RisingWave streaming demo job: datagen (100 rows/s) -> Iceberg table demo.orders_rw via Lakekeeper REST catalog.
-- Executed idempotently by rdl-init::step_stream_risingwave over PostgreSQL wire protocol (:4566).

CREATE SOURCE IF NOT EXISTS orders_rw_source (
    order_id BIGINT,
    customer_id BIGINT,
    amount DOUBLE PRECISION,
    status VARCHAR,
    ts TIMESTAMPTZ
) WITH (
    connector = 'datagen',
    fields.order_id.kind = 'sequence',
    fields.order_id.start = '1',
    fields.order_id.end = '1000000000000',
    fields.customer_id.kind = 'random',
    fields.customer_id.min = '1',
    fields.customer_id.max = '10000',
    fields.amount.kind = 'random',
    fields.amount.min = '1',
    fields.amount.max = '10000',
    fields.status.kind = 'random',
    fields.status.length = '8',
    fields.ts.kind = 'random',
    fields.ts.max_past = '5s',
    fields.ts.max_past_mode = 'relative',
    datagen.rows.per.second = '100'
);

-- T02 Q6 / T11 switch:
-- `enable_compaction` defaults to 'false' (matching RisingWave v3.1.2 IcebergConfig default)
-- so external iceberg-compaction (T11) can manage demo.orders_rw without concurrent commit conflicts.
-- T11 or operators can toggle this via `ALTER SINK orders_rw_sink SET (enable_compaction = 'false')`
-- or by setting `RDL_RISINGWAVE_ENABLE_COMPACTION=true|false` before `rdl up --stream risingwave`.
CREATE SINK IF NOT EXISTS orders_rw_sink
FROM orders_rw_source
WITH (
    connector = 'iceberg',
    type = 'append-only',
    catalog.type = 'rest',
    catalog.uri = 'http://lakekeeper:8181/catalog',
    warehouse.path = 'lake',
    database.name = 'demo',
    table.name = 'orders_rw',
    s3.endpoint = 'http://rustfs:9000',
    s3.region = 'us-east-1',
    s3.path.style.access = 'true',
    vended_credentials = 'true',
    create_table_if_not_exists = 'true',
    commit_checkpoint_interval = 60,
    enable_compaction = 'false'
);
