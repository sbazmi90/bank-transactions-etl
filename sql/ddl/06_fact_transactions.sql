-- ---------------------------------------------------------------------------
-- 06_fact_transactions.sql
-- Grain: one row per posted/pending transaction.
--
-- Foreign-key columns reference the surrogate keys of the dimension tables.
-- ``signed_amount`` is the analytics-friendly amount: positive for credits
-- (money in) and negative for debits (money out).  It is computed at load
-- time so downstream queries don't have to remember the convention.
--
-- Indexes:  DuckDB doesn't enforce FK constraints at insert time but it does
-- use them for query optimisation; we keep them for documentation and so
-- the schema is portable to Postgres/Snowflake with no edits.
-- ---------------------------------------------------------------------------

DROP TABLE IF EXISTS dwh.fact_transactions;
CREATE TABLE dwh.fact_transactions (
    txn_id            VARCHAR        PRIMARY KEY,
    account_sk        BIGINT         NOT NULL REFERENCES dwh.dim_account(account_sk),
    merchant_sk       BIGINT         NOT NULL REFERENCES dwh.dim_merchant(merchant_sk),
    date_sk           INTEGER        NOT NULL REFERENCES dwh.dim_date(date_sk),
    txn_timestamp     TIMESTAMP      NOT NULL,
    amount            DECIMAL(18, 2) NOT NULL,
    signed_amount     DECIMAL(18, 2) NOT NULL,   -- + for credits, - for debits
    currency          VARCHAR        NOT NULL,
    direction         VARCHAR        NOT NULL,
    status            VARCHAR        NOT NULL,
    clean_description VARCHAR,
    loaded_at         TIMESTAMP      DEFAULT CURRENT_TIMESTAMP
);
