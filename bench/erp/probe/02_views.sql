-- T46 ERP probe, step 1: materialize the latest state per primary key, then write the lake
-- from that state (docs/ERP.md 3.2). Never forward the raw change stream to the sink:
-- a delete event has no delivery_date, so only the materialized old row can retract the
-- row from its old partition.

-- Latest event per key by change_seq. Duplicates (same change_seq, same content) and
-- late events with an older change_seq never replace the kept row. Tombstones (op = 'D')
-- are kept here so that a late older event cannot resurrect a deleted key.
CREATE MATERIALIZED VIEW IF NOT EXISTS erp_order_item_latest AS
SELECT
    order_id, item_no, op, change_seq, store_id, sku_id, delivery_date, delivery_mode,
    status, ordered_qty_milli, picked_qty_milli, unit_price_cents, amount_cents, order_ts, note
FROM (
    SELECT
        order_id, item_no, op, change_seq, store_id, sku_id, delivery_date, delivery_mode,
        status, ordered_qty_milli, picked_qty_milli, unit_price_cents, amount_cents, order_ts,
        note,
        row_number() OVER (PARTITION BY order_id, item_no ORDER BY change_seq DESC) AS rn
    FROM erp_order_item_src
) latest
WHERE rn = 1;

-- Live rows only, in the column order and names of the Iceberg tables
-- (quantities DECIMAL(18,3), money DECIMAL(18,2)).
CREATE MATERIALIZED VIEW IF NOT EXISTS erp_order_item_live AS
SELECT
    order_id,
    item_no,
    store_id,
    sku_id,
    delivery_date,
    delivery_mode,
    status,
    CAST(ordered_qty_milli AS DECIMAL) / 1000 AS ordered_qty,
    CAST(picked_qty_milli AS DECIMAL) / 1000 AS picked_qty,
    CAST(unit_price_cents AS DECIMAL) / 100 AS unit_price,
    CAST(amount_cents AS DECIMAL) / 100 AS amount,
    order_ts,
    note,
    change_seq
FROM erp_order_item_latest
WHERE op <> 'D';
