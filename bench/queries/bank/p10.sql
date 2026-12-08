-- P10 费用分摊 / Allocate month-to-date head-office cost-center expenses to branches by rule weight
-- (one-to-many expansion) and combine with each branch's own P&L.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31, MONTH_START=2026-03-01. Cost-center postings are in CNY.
-- Joins: one-to-many (expense lines ⨝ allocation_rule), RIGHT (allocated ⟖ branch), LEFT (own P&L).
WITH cc_cost AS (
    SELECT
        e.cost_center_id,
        CASE WHEN e.debit_credit = 'D' THEN e.amount ELSE -e.amount END AS cost
    FROM bank.gl_entry e
    WHERE e.cost_center_id IS NOT NULL
      AND e.posting_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
),
allocated AS (
    SELECT
        r.branch_id,
        CAST(SUM(c.cost * r.weight) AS DECIMAL(20, 2)) AS allocated_cost_cny,
        COUNT(*) AS allocation_lines
    FROM cc_cost c
    JOIN bank.allocation_rule r ON r.cost_center_id = c.cost_center_id
    GROUP BY r.branch_id
),
own AS (
    SELECT
        e.branch_id,
        CAST(SUM((CASE WHEN e.debit_credit = 'C' THEN e.amount ELSE -e.amount END) * f.rate_to_cny)
             AS DECIMAL(20, 2)) AS own_profit_cny
    FROM bank.gl_entry e
    JOIN bank.gl_account g ON g.gl_account_id = e.gl_account_id
    JOIN bank.fx_rate f ON f.rate_date = e.posting_date AND f.currency = e.currency
    WHERE e.posting_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
      AND g.pnl_category IS NOT NULL
      AND e.cost_center_id IS NULL
    GROUP BY e.branch_id
)
SELECT
    b.branch_id,
    b.region_id,
    o.own_profit_cny,
    a.allocated_cost_cny,
    a.allocation_lines,
    COALESCE(o.own_profit_cny, CAST(0 AS DECIMAL(20, 2)))
        - COALESCE(a.allocated_cost_cny, CAST(0 AS DECIMAL(20, 2))) AS profit_after_allocation_cny
FROM allocated a
RIGHT JOIN bank.branch b ON b.branch_id = a.branch_id
LEFT JOIN own o ON o.branch_id = b.branch_id
ORDER BY b.branch_id
