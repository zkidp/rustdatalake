-- P7 数据质量：借贷不平衡的批次 / Ledger batches whose debits and credits do not balance.
-- Workload: T29 simulated bank daily P&L job (synthetic data only).
-- Scans the whole ledger (all posting days); amounts are in the batch currency.
-- Joins: none (aggregation with HAVING).
SELECT
    batch_id,
    MIN(posting_date) AS posting_date,
    MIN(branch_id) AS branch_id,
    SUM(CASE WHEN debit_credit = 'D' THEN amount END) AS debit_total,
    SUM(CASE WHEN debit_credit = 'C' THEN amount END) AS credit_total,
    SUM(CASE WHEN debit_credit = 'D' THEN amount ELSE -amount END) AS imbalance
FROM bank.gl_entry
GROUP BY batch_id
HAVING SUM(CASE WHEN debit_credit = 'D' THEN amount ELSE -amount END) <> 0
ORDER BY batch_id
