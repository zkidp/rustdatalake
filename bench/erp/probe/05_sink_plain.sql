-- T46 ERP probe, step 2: the control table without delete files.
-- Created only after the change stream has stopped and both lake tables are correct:
-- the sink backfills the current snapshot of erp_order_item_live as plain inserts
-- (force_append_only drops nothing here because no further changes arrive), and the test
-- drops the sink once the row count matches. Same schema and partitioning as the others.
CREATE SINK IF NOT EXISTS erp_plain_sink
FROM erp_order_item_live
WITH (
    connector = 'iceberg',
    type = 'append-only',
    force_append_only = 'true',
    catalog.type = 'rest',
    catalog.uri = 'http://lakekeeper:8181/catalog',
    warehouse.path = 'lake',
    database.name = 'erp_probe',
    table.name = 'online_order_item_plain',
    s3.endpoint = 'http://rustfs:9000',
    s3.region = 'us-east-1',
    s3.path.style.access = 'true',
    vended_credentials = 'true',
    commit_checkpoint_interval = 10,
    enable_compaction = 'false'
);
