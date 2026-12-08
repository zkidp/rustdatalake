-- P5 近 30 天每日净利润的日环比与周同比 / Daily branch net profit over the last 30 days with day-over-day
-- (LAG 1) and week-over-week (LAG 7) changes.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31, WINDOW_START=2026-03-02 (AS_OF - 29 days).
-- Joins: inner (gl_entry ⨝ gl_account ⨝ fx_rate); window functions LAG.
WITH daily AS (
    SELECT
        e.branch_id,
        e.posting_date,
        CAST(SUM((CASE WHEN e.debit_credit = 'C' THEN e.amount ELSE -e.amount END) * f.rate_to_cny)
             AS DECIMAL(20, 2)) AS net_profit
    FROM bank.gl_entry e
    JOIN bank.gl_account g ON g.gl_account_id = e.gl_account_id
    JOIN bank.fx_rate f ON f.rate_date = e.posting_date AND f.currency = e.currency
    WHERE e.posting_date BETWEEN DATE '2026-03-02' AND DATE '2026-03-31'
      AND g.pnl_category IS NOT NULL
    GROUP BY e.branch_id, e.posting_date
)
SELECT
    branch_id,
    posting_date,
    net_profit,
    LAG(net_profit, 1) OVER (PARTITION BY branch_id ORDER BY posting_date) AS prev_day_net_profit,
    net_profit - LAG(net_profit, 1) OVER (PARTITION BY branch_id ORDER BY posting_date) AS day_over_day,
    net_profit - LAG(net_profit, 7) OVER (PARTITION BY branch_id ORDER BY posting_date) AS week_over_week
FROM daily
ORDER BY branch_id, posting_date
