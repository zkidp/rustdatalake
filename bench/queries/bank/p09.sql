-- P9 FTP 资金成本 / 30-day funds-transfer-pricing charge and FTP-adjusted net interest income by
-- branch × product line. Large-to-large join: account_balance (30 days) ⨝ account ⨝ ftp_rate.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31, WINDOW_START=2026-03-02.
-- FTP sign: ASSET products are charged (-), LIABILITY products are credited (+).
-- Each balance is converted to CNY and rounded to cents before applying the daily FTP rate so
-- the arithmetic stays within DECIMAL(38) in both engines.
-- Joins: inner (big ⨝ big), LEFT (ftp ⨝ nii).
WITH ftp AS (
    SELECT
        a.branch_id,
        p.product_line,
        CAST(SUM(CASE WHEN p.ftp_direction = 'ASSET'
                      THEN -(CAST(bal.balance * fx.rate_to_cny AS DECIMAL(20, 2)) * r.daily_rate)
                      ELSE CAST(bal.balance * fx.rate_to_cny AS DECIMAL(20, 2)) * r.daily_rate
                 END) AS DECIMAL(20, 2)) AS ftp_cny,
        COUNT(*) AS balance_rows
    FROM bank.account_balance bal
    JOIN bank.account a ON a.account_id = bal.account_id
    JOIN bank.product p ON p.product_id = a.product_id
    JOIN bank.ftp_rate r
      ON r.product_id = a.product_id
     AND r.tenor_bucket = a.tenor_bucket
     AND r.rate_date = bal.balance_date
    JOIN bank.fx_rate fx ON fx.rate_date = bal.balance_date AND fx.currency = bal.currency
    WHERE bal.balance_date BETWEEN DATE '2026-03-02' AND DATE '2026-03-31'
      AND p.ftp_direction <> 'NONE'
    GROUP BY a.branch_id, p.product_line
),
nii AS (
    SELECT
        e.branch_id,
        p.product_line,
        CAST(SUM((CASE WHEN e.debit_credit = 'C' THEN e.amount ELSE -e.amount END) * f.rate_to_cny)
             AS DECIMAL(20, 2)) AS nii_cny
    FROM bank.gl_entry e
    JOIN bank.gl_account g ON g.gl_account_id = e.gl_account_id
    JOIN bank.product p ON p.product_id = e.product_id
    JOIN bank.fx_rate f ON f.rate_date = e.posting_date AND f.currency = e.currency
    WHERE e.posting_date BETWEEN DATE '2026-03-02' AND DATE '2026-03-31'
      AND g.pnl_category IN ('INTEREST_INCOME', 'INTEREST_EXPENSE')
    GROUP BY e.branch_id, p.product_line
)
SELECT
    t.branch_id,
    t.product_line,
    n.nii_cny,
    t.ftp_cny,
    COALESCE(n.nii_cny, CAST(0 AS DECIMAL(20, 2))) + t.ftp_cny AS nii_after_ftp_cny,
    t.balance_rows
FROM ftp t
LEFT JOIN nii n ON n.branch_id = t.branch_id AND n.product_line = t.product_line
ORDER BY t.branch_id, t.product_line
