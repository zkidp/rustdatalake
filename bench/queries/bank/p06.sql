-- P6 区域内分行排名（当月净利润）/ Rank branches within their region by month-to-date net profit.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31, MONTH_START=2026-03-01.
-- Joins: inner (gl_entry ⨝ gl_account ⨝ fx_rate, mtd ⨝ branch); window function RANK.
WITH mtd AS (
    SELECT
        e.branch_id,
        CAST(SUM((CASE WHEN e.debit_credit = 'C' THEN e.amount ELSE -e.amount END) * f.rate_to_cny)
             AS DECIMAL(20, 2)) AS mtd_net_profit
    FROM bank.gl_entry e
    JOIN bank.gl_account g ON g.gl_account_id = e.gl_account_id
    JOIN bank.fx_rate f ON f.rate_date = e.posting_date AND f.currency = e.currency
    WHERE e.posting_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
      AND g.pnl_category IS NOT NULL
    GROUP BY e.branch_id
)
SELECT
    b.region_id,
    m.branch_id,
    m.mtd_net_profit,
    RANK() OVER (PARTITION BY b.region_id ORDER BY m.mtd_net_profit DESC) AS region_rank
FROM mtd m
JOIN bank.branch b ON b.branch_id = m.branch_id
ORDER BY b.region_id, region_rank, m.branch_id
