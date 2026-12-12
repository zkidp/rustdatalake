-- T46 ERP probe: copy-on-write upsert sink (plan B: RisingWave merges, our compactor never
-- touches this table). In v3.1.2 a copy-on-write sink commits to the `ingestion` branch and
-- only RisingWave's Iceberg compaction (run by the dedicated_iceberg compactor node in
-- bench/erp/probe/compose.yaml) publishes merged, delete-free snapshots to `main`, so
-- enable_compaction must be on for the table to become readable at all.
-- No compaction.type: copy-on-write picks its policy itself (`full` without a license).
CREATE SINK IF NOT EXISTS erp_cow_sink
FROM erp_order_item_live
WITH (
    connector = 'iceberg',
    type = 'upsert',
    primary_key = 'order_id,item_no',
    write_mode = 'copy-on-write',
    catalog.type = 'rest',
    catalog.uri = 'http://lakekeeper:8181/catalog',
    warehouse.path = 'lake',
    database.name = 'erp_probe',
    table.name = 'online_order_item_cow',
    s3.endpoint = 'http://rustfs:9000',
    s3.region = 'us-east-1',
    s3.path.style.access = 'true',
    vended_credentials = 'true',
    commit_checkpoint_interval = 10,
    enable_compaction = 'true',
    compaction_interval_sec = 60
);
