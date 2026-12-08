-- P8 写回：把 P1 的结果追加到 Iceberg 表 bank.pnl_daily / Write the P1 result back to bank.pnl_daily.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31.
-- DataFusion executes this through iceberg-datafusion 0.11 IcebergTableProvider::insert_into
-- (append only); Spark executes it through the Iceberg SparkCatalog. The benchmark checks that
-- the table grew by exactly the number of rows P1 returned in the same round.
INSERT INTO bank.pnl_daily
SELECT
    DATE '2026-03-31' AS as_of_date,
    e.branch_id,
    b.region_id,
    g.pnl_category,
    CAST(SUM((CASE WHEN e.debit_credit = 'C' THEN e.amount ELSE -e.amount END) * f.rate_to_cny)
         AS DECIMAL(20, 2)) AS amount_cny,
    COUNT(*) AS entry_count
FROM bank.gl_entry e
JOIN bank.gl_account g ON g.gl_account_id = e.gl_account_id
JOIN bank.branch b ON b.branch_id = e.branch_id
JOIN bank.fx_rate f ON f.rate_date = e.posting_date AND f.currency = e.currency
WHERE e.posting_date = DATE '2026-03-31'
  AND g.pnl_category IS NOT NULL
GROUP BY e.branch_id, b.region_id, g.pnl_category
