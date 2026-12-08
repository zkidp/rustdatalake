-- P12 预算全量对比 / Year-to-date actual vs budget by branch × GL account × month with FULL OUTER JOIN;
-- rows with actual but no budget and budget but no actual are both kept and labelled.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31, YEAR_START=2026-01-01.
-- Joins: inner (actual side), FULL OUTER (actual ⟗ budget).
WITH actual AS (
    SELECT
        e.branch_id,
        e.gl_account_id,
        CAST(EXTRACT(MONTH FROM e.posting_date) AS INT) AS period_month,
        CAST(SUM((CASE WHEN e.debit_credit = g.normal_side THEN e.amount ELSE -e.amount END) * f.rate_to_cny)
             AS DECIMAL(20, 2)) AS actual_cny
    FROM bank.gl_entry e
    JOIN bank.gl_account g ON g.gl_account_id = e.gl_account_id
    JOIN bank.fx_rate f ON f.rate_date = e.posting_date AND f.currency = e.currency
    WHERE e.posting_date BETWEEN DATE '2026-01-01' AND DATE '2026-03-31'
      AND g.pnl_category IS NOT NULL
    GROUP BY e.branch_id, e.gl_account_id, CAST(EXTRACT(MONTH FROM e.posting_date) AS INT)
),
plan AS (
    SELECT branch_id, gl_account_id, budget_month AS period_month, amount AS budget_cny
    FROM bank.budget
    WHERE budget_year = CAST(EXTRACT(YEAR FROM DATE '2026-03-31') AS INT)
      AND budget_month <= CAST(EXTRACT(MONTH FROM DATE '2026-03-31') AS INT)
)
SELECT * FROM (
SELECT
    COALESCE(a.branch_id, p.branch_id) AS branch_id,
    COALESCE(a.gl_account_id, p.gl_account_id) AS gl_account_id,
    COALESCE(a.period_month, p.period_month) AS period_month,
    a.actual_cny,
    p.budget_cny,
    CASE
        WHEN a.branch_id IS NULL THEN 'BUDGET_ONLY'
        WHEN p.branch_id IS NULL THEN 'ACTUAL_ONLY'
        ELSE 'BOTH'
    END AS match_status
FROM actual a
FULL OUTER JOIN plan p
  ON p.branch_id = a.branch_id
 AND p.gl_account_id = a.gl_account_id
 AND p.period_month = a.period_month
) reconciled
ORDER BY branch_id, gl_account_id, period_month
