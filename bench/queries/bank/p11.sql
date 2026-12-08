-- P11 账户维度对账 / Account reconciliation:
--   MISSING_ACCRUAL: active interest-bearing accounts with a positive balance on AS_OF but no
--     interest accrual posting that day (account LEFT JOIN same-day entries ... IS NULL, plus an
--     EXISTS semi join on product);
--   CLOSED_ACCOUNT_ENTRY: month-to-date postings to accounts that are closed (NOT EXISTS anti join).
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- As-of dates: AS_OF=2026-03-31, MONTH_START=2026-03-01. Amounts are in the account currency.
-- Joins: inner, LEFT anti (IS NULL), semi (EXISTS), anti (NOT EXISTS).
SELECT * FROM (
    SELECT
        'MISSING_ACCRUAL' AS check_type,
        a.account_id,
        a.branch_id,
        CAST(bal.balance AS DECIMAL(20, 2)) AS amount,
        CAST(0 AS BIGINT) AS entry_count
    FROM bank.account a
    JOIN bank.account_balance bal
      ON bal.account_id = a.account_id
     AND bal.balance_date = DATE '2026-03-31'
    LEFT JOIN (
        SELECT DISTINCT e.account_id
        FROM bank.gl_entry e
        JOIN bank.gl_account g ON g.gl_account_id = e.gl_account_id
        WHERE e.posting_date = DATE '2026-03-31'
          AND e.account_id IS NOT NULL
          AND g.pnl_category IN ('INTEREST_INCOME', 'INTEREST_EXPENSE')
    ) accrued ON accrued.account_id = a.account_id
    WHERE a.status = 'ACTIVE'
      AND bal.balance > 0
      AND accrued.account_id IS NULL
      AND EXISTS (
          SELECT 1 FROM bank.product p
          WHERE p.product_id = a.product_id AND p.interest_bearing
      )
    UNION ALL
    SELECT
        'CLOSED_ACCOUNT_ENTRY' AS check_type,
        e.account_id,
        MIN(e.branch_id) AS branch_id,
        CAST(SUM(e.amount) AS DECIMAL(20, 2)) AS amount,
        COUNT(*) AS entry_count
    FROM bank.gl_entry e
    WHERE e.posting_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
      AND e.account_id IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM bank.account a
          WHERE a.account_id = e.account_id AND a.status <> 'CLOSED'
      )
    GROUP BY e.account_id
) checks
ORDER BY check_type, account_id
