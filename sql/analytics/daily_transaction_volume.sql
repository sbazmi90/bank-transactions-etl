-- ---------------------------------------------------------------------------
-- analytics.daily_transaction_volume
-- One row per calendar day: total count and value of transactions.
-- Weekends are flagged so analysts can quickly compare weekday vs weekend
-- patterns without re-joining dim_date.
-- ---------------------------------------------------------------------------

CREATE OR REPLACE VIEW analytics.daily_transaction_volume AS
SELECT
    d.full_date,
    d.day_name,
    d.is_weekend,
    COUNT(*)                                    AS txn_count,
    ROUND(SUM(f.amount), 2)                     AS gross_volume,
    ROUND(SUM(CASE WHEN f.direction = 'debit'  THEN f.amount ELSE 0 END), 2) AS debit_volume,
    ROUND(SUM(CASE WHEN f.direction = 'credit' THEN f.amount ELSE 0 END), 2) AS credit_volume
FROM dwh.fact_transactions f
JOIN dwh.dim_date d ON d.date_sk = f.date_sk
WHERE f.status = 'posted'
GROUP BY d.full_date, d.day_name, d.is_weekend
ORDER BY d.full_date;
