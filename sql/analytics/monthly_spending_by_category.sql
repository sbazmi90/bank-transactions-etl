-- ---------------------------------------------------------------------------
-- analytics.monthly_spending_by_category
-- One row per (year-month, category): total dollars spent.
-- Only ``debit`` transactions on ``posted`` rows are counted as "spending".
-- ---------------------------------------------------------------------------

CREATE OR REPLACE VIEW analytics.monthly_spending_by_category AS
SELECT
    d.year,
    d.month,
    printf('%04d-%02d', d.year, d.month)        AS year_month,
    m.category,
    COUNT(*)                                    AS txn_count,
    ROUND(SUM(f.amount), 2)                     AS total_spend,
    ROUND(AVG(f.amount), 2)                     AS avg_txn_amount
FROM dwh.fact_transactions f
JOIN dwh.dim_date     d ON d.date_sk     = f.date_sk
JOIN dwh.dim_merchant m ON m.merchant_sk = f.merchant_sk
WHERE f.direction = 'debit'
  AND f.status    = 'posted'
GROUP BY d.year, d.month, m.category
ORDER BY d.year, d.month, total_spend DESC;
