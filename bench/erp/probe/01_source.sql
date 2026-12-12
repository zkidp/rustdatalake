-- T46 ERP probe, step 1: change events for erp_probe.online_order_item.
-- Topic: 8 partitions, message key = primary key (order_id:item_no), JSON values.
-- Every event carries change_seq (strictly increasing per key). op is I / U / D.
-- Delete events carry only the key, op and change_seq: the latest-state view below
-- supplies the full old row (including the old delivery_date) when the row is retracted.
-- Executed by crates/rdl-cli/tests/it_erp_probe.rs over the PostgreSQL protocol (:4566).

CREATE SOURCE IF NOT EXISTS erp_order_item_src (
    order_id BIGINT,
    item_no INT,
    op VARCHAR,
    change_seq BIGINT,
    store_id INT,
    sku_id BIGINT,
    delivery_date DATE,
    delivery_mode VARCHAR,
    status VARCHAR,
    ordered_qty_milli BIGINT,
    picked_qty_milli BIGINT,
    unit_price_cents BIGINT,
    amount_cents BIGINT,
    order_ts TIMESTAMPTZ,
    note VARCHAR
) WITH (
    connector = 'kafka',
    topic = 'erp.online_order_item',
    properties.bootstrap.server = 'redpanda:29092',
    scan.startup.mode = 'earliest'
) FORMAT PLAIN ENCODE JSON;
