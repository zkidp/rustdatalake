-- T34 Iceberg lakehouse sinks: persist raw txn and decisions streams to Lakekeeper + RustFS.
-- Off the online decision path; external rdl-compactor handles small-file compaction
-- (`enable_compaction = 'false'` avoids concurrent commit conflicts, per T11).

CREATE SINK IF NOT EXISTS txn_iceberg_sink
FROM txn_src
WITH (
    connector = 'iceberg',
    type = 'append-only',
    force_append_only = 'true',
    catalog.type = 'rest',
    catalog.uri = 'http://lakekeeper:8181/catalog',
    warehouse.path = 'lake',
    database.name = 'fraud',
    table.name = 'txn',
    s3.endpoint = 'http://rustfs:9000',
    s3.region = 'us-east-1',
    s3.path.style.access = 'true',
    vended_credentials = 'true',
    create_table_if_not_exists = 'true',
    commit_checkpoint_interval = :iceberg_commit_interval,
    enable_compaction = 'false'
);

CREATE SINK IF NOT EXISTS decisions_iceberg_sink
FROM decisions_src
WITH (
    connector = 'iceberg',
    type = 'append-only',
    force_append_only = 'true',
    catalog.type = 'rest',
    catalog.uri = 'http://lakekeeper:8181/catalog',
    warehouse.path = 'lake',
    database.name = 'fraud',
    table.name = 'decisions',
    s3.endpoint = 'http://rustfs:9000',
    s3.region = 'us-east-1',
    s3.path.style.access = 'true',
    vended_credentials = 'true',
    create_table_if_not_exists = 'true',
    commit_checkpoint_interval = :iceberg_commit_interval,
    enable_compaction = 'false'
);
