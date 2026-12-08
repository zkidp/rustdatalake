-- P1 当日各分行损益 / Daily branch P&L by P&L category, converted to CNY at the day's rate.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31 (the benchmark rebases date literals for the incremental day).
-- Joins: inner (gl_entry ⨝ gl_account ⨝ branch ⨝ fx_rate).
SELECT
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
ORDER BY e.branch_id, g.pnl_category
