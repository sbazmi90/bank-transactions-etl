-- ---------------------------------------------------------------------------
-- analytics.top_merchants
-- The 25 merchants with the highest total debit volume across the dataset.
-- The "Unknown" merchant placeholder is excluded so the view reflects real
-- vendor activity only.
-- ---------------------------------------------------------------------------

CREATE OR REPLACE VIEW analytics.top_merchants AS
SELECT
    m.merchant_name,
    m.category,
    m.country,
    COUNT(*)                                    AS txn_count,
    ROUND(SUM(f.amount), 2)                     AS total_spend,
    ROUND(AVG(f.amount), 2)                     AS avg_txn_amount
FROM dwh.fact_transactions f
JOIN dwh.dim_merchant m ON m.merchant_sk = f.merchant_sk
WHERE f.direction      = 'debit'
  AND f.status         = 'posted'
  AND m.merchant_id IS NOT NULL          -- exclude the synthetic 'Unknown' row
GROUP BY m.merchant_name, m.category, m.country
ORDER BY total_spend DESC
LIMIT 25;
