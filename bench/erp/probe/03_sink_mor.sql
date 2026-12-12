-- T46 ERP probe: merge-on-read upsert sink (plan A: our compactor merges the delete files).
-- The table is created beforehand by it_erp_probe (partitioned by identity(delivery_date)).
-- RisingWave's own Iceberg compaction stays off so only `rdl compact` commits rewrites.
CREATE SINK IF NOT EXISTS erp_mor_sink
FROM erp_order_item_live
WITH (
    connector = 'iceberg',
    type = 'upsert',
    primary_key = 'order_id,item_no',
    write_mode = 'merge-on-read',
    catalog.type = 'rest',
    catalog.uri = 'http://lakekeeper:8181/catalog',
    warehouse.path = 'lake',
    database.name = 'erp_probe',
    table.name = 'online_order_item_mor',
    s3.endpoint = 'http://rustfs:9000',
    s3.region = 'us-east-1',
    s3.path.style.access = 'true',
    vended_credentials = 'true',
    commit_checkpoint_interval = 10,
    enable_compaction = 'false'
);
