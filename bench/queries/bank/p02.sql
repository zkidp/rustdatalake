-- P2 各分行月累计（MTD）和年累计（YTD）净利润 / Branch MTD and YTD net profit in CNY.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31, MONTH_START=2026-03-01, YEAR_START=2026-01-01.
-- Joins: inner (fx_rate), semi join (IN subquery on P&L accounts).
SELECT
    e.branch_id,
    CAST(SUM(CASE WHEN e.posting_date >= DATE '2026-03-01'
                  THEN (CASE WHEN e.debit_credit = 'C' THEN e.amount ELSE -e.amount END) * f.rate_to_cny
             END) AS DECIMAL(20, 2)) AS mtd_net_profit,
    CAST(SUM((CASE WHEN e.debit_credit = 'C' THEN e.amount ELSE -e.amount END) * f.rate_to_cny)
         AS DECIMAL(20, 2)) AS ytd_net_profit
FROM bank.gl_entry e
JOIN bank.fx_rate f ON f.rate_date = e.posting_date AND f.currency = e.currency
WHERE e.posting_date BETWEEN DATE '2026-01-01' AND DATE '2026-03-31'
  AND e.gl_account_id IN (
      SELECT gl_account_id FROM bank.gl_account WHERE pnl_category IS NOT NULL
  )
GROUP BY e.branch_id
ORDER BY e.branch_id
