-- P3 分行 × 产品线的净利息收入（MTD）/ Month-to-date net interest income by branch and product line.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31, MONTH_START=2026-03-01.
-- Joins: inner (gl_entry ⨝ gl_account ⨝ product ⨝ fx_rate).
SELECT
    e.branch_id,
    p.product_line,
    CAST(SUM(CASE WHEN g.pnl_category = 'INTEREST_INCOME'
                  THEN (CASE WHEN e.debit_credit = 'C' THEN e.amount ELSE -e.amount END) * f.rate_to_cny
             END) AS DECIMAL(20, 2)) AS interest_income,
    CAST(SUM(CASE WHEN g.pnl_category = 'INTEREST_EXPENSE'
                  THEN (CASE WHEN e.debit_credit = 'D' THEN e.amount ELSE -e.amount END) * f.rate_to_cny
             END) AS DECIMAL(20, 2)) AS interest_expense,
    CAST(SUM((CASE WHEN e.debit_credit = 'C' THEN e.amount ELSE -e.amount END) * f.rate_to_cny)
         AS DECIMAL(20, 2)) AS net_interest_income
FROM bank.gl_entry e
JOIN bank.gl_account g ON g.gl_account_id = e.gl_account_id
JOIN bank.product p ON p.product_id = e.product_id
JOIN bank.fx_rate f ON f.rate_date = e.posting_date AND f.currency = e.currency
WHERE e.posting_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  AND g.pnl_category IN ('INTEREST_INCOME', 'INTEREST_EXPENSE')
GROUP BY e.branch_id, p.product_line
ORDER BY e.branch_id, p.product_line
