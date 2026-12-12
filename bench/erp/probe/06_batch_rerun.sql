-- T46 ERP probe, step 5: rerun without INSERT OVERWRITE (docs/ERP.md 4.4).
-- Run through `rdl sql -e`, one statement per process; it_erp_probe substitutes
-- {run_id} and {date} and runs the sections below by their `-- name:` marker.
-- Result tables only ever get appends. A run is visible only after its batch_run row.

-- name: summary
-- One business date of one run: written first, possibly by several processes.
INSERT INTO erp_probe.daily_summary
SELECT
    CAST({run_id} AS BIGINT) AS run_id,
    delivery_date,
    count(*) AS row_count,
    CAST(sum(amount) AS DECIMAL(18, 2)) AS amount_sum
FROM erp_probe.online_order_item_mor
WHERE delivery_date = DATE '{date}'
GROUP BY delivery_date;

-- name: success
-- Last write of a run for that date: marks it as the one readers use.
INSERT INTO erp_probe.batch_run
VALUES (CAST({run_id} AS BIGINT), DATE '{date}', 'SUCCESS');

-- name: latest_run
-- Two-step read, step 1: the latest successful run of a date.
SELECT max(run_id) AS run_id
FROM erp_probe.batch_run
WHERE status = 'SUCCESS' AND business_date = DATE '{date}';

-- name: read_two_step
-- Two-step read, step 2: {run_id} is the constant from latest_run.
SELECT delivery_date, row_count, amount_sum
FROM erp_probe.daily_summary
WHERE delivery_date = DATE '{date}' AND run_id = {run_id};

-- name: read_one_step
-- One-step read: the run filter is a scalar subquery.
SELECT delivery_date, row_count, amount_sum
FROM erp_probe.daily_summary
WHERE delivery_date = DATE '{date}'
  AND run_id = (
    SELECT max(run_id)
    FROM erp_probe.batch_run
    WHERE status = 'SUCCESS' AND business_date = DATE '{date}'
  );
