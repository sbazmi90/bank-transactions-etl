-- ---------------------------------------------------------------------------
-- analytics.account_cashflow
-- Monthly cashflow per account:  inflow (credits), outflow (debits), and net.
-- Useful for spotting accounts with persistently negative net flow.
-- ---------------------------------------------------------------------------

CREATE OR REPLACE VIEW analytics.account_cashflow AS
SELECT
    a.account_id,
    a.account_type,
    a.currency,
    c.name                                                  AS customer_name,
    d.year,
    d.month,
    printf('%04d-%02d', d.year, d.month)                    AS year_month,
    ROUND(SUM(CASE WHEN f.direction = 'credit' THEN f.amount ELSE 0 END), 2) AS inflow,
    ROUND(SUM(CASE WHEN f.direction = 'debit'  THEN f.amount ELSE 0 END), 2) AS outflow,
    ROUND(SUM(f.signed_amount), 2)                          AS net_cashflow,
    COUNT(*)                                                AS txn_count
FROM dwh.fact_transactions f
JOIN dwh.dim_account  a ON a.account_sk  = f.account_sk
JOIN dwh.dim_customer c ON c.customer_sk = a.customer_sk
JOIN dwh.dim_date     d ON d.date_sk     = f.date_sk
WHERE f.status = 'posted'
GROUP BY a.account_id, a.account_type, a.currency, c.name, d.year, d.month
ORDER BY a.account_id, d.year, d.month;
