-- P4 实际对比预算（MTD，取偏差最大的前 50）/ MTD actual vs budget by branch × GL account, top 50 deviations.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31, MONTH_START=2026-03-01.
-- Amounts use the account's natural sign (income: credit - debit, expense: debit - credit).
-- variance_ratio is a derived DOUBLE rounded to 4 decimals; all amounts stay DECIMAL.
-- Joins: inner (gl_entry ⨝ gl_account ⨝ fx_rate, actual ⨝ budget).
WITH actual AS (
    SELECT
        e.branch_id,
        e.gl_account_id,
        CAST(SUM((CASE WHEN e.debit_credit = g.normal_side THEN e.amount ELSE -e.amount END) * f.rate_to_cny)
             AS DECIMAL(20, 2)) AS actual_cny
    FROM bank.gl_entry e
    JOIN bank.gl_account g ON g.gl_account_id = e.gl_account_id
    JOIN bank.fx_rate f ON f.rate_date = e.posting_date AND f.currency = e.currency
    WHERE e.posting_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
      AND g.pnl_category IS NOT NULL
    GROUP BY e.branch_id, e.gl_account_id
)
SELECT
    a.branch_id,
    a.gl_account_id,
    a.actual_cny,
    bu.amount AS budget_cny,
    a.actual_cny - bu.amount AS variance_cny,
    ROUND(CAST(a.actual_cny - bu.amount AS DOUBLE) / CAST(NULLIF(bu.amount, 0) AS DOUBLE), 4) AS variance_ratio
FROM actual a
JOIN bank.budget bu
  ON bu.branch_id = a.branch_id
 AND bu.gl_account_id = a.gl_account_id
 AND bu.budget_year = CAST(EXTRACT(YEAR FROM DATE '2026-03-31') AS INT)
 AND bu.budget_month = CAST(EXTRACT(MONTH FROM DATE '2026-03-31') AS INT)
ORDER BY ABS(a.actual_cny - bu.amount) DESC, a.branch_id, a.gl_account_id
LIMIT 50
