-- ---------------------------------------------------------------------------
-- 01_staging.sql
-- Landing-zone tables that mirror the raw CSVs 1:1.
--
-- The transform layer reads from these tables, applies cleaning rules, and
-- writes into the ``dwh`` schema.  Keeping staging separate makes it easy to:
--   * re-run transforms without re-reading the source files,
--   * inspect raw values when investigating data-quality issues,
--   * diff staging vs. dwh to validate the transform layer.
--
-- All staging tables are dropped and recreated at the start of each pipeline
-- run, so any schema columns/types here can change freely.
-- ---------------------------------------------------------------------------

DROP TABLE IF EXISTS staging.customers;
CREATE TABLE staging.customers (
    customer_id    VARCHAR,
    name           VARCHAR,
    signup_date    DATE,
    home_city      VARCHAR,
    home_country   VARCHAR
);

DROP TABLE IF EXISTS staging.accounts;
CREATE TABLE staging.accounts (
    account_id     VARCHAR,
    customer_id    VARCHAR,
    account_type   VARCHAR,
    currency       VARCHAR,
    open_date      DATE
);

DROP TABLE IF EXISTS staging.merchants;
CREATE TABLE staging.merchants (
    merchant_id    VARCHAR,
    merchant_name  VARCHAR,
    category       VARCHAR,
    country        VARCHAR
);

DROP TABLE IF EXISTS staging.transactions;
CREATE TABLE staging.transactions (
    txn_id            VARCHAR,
    account_id        VARCHAR,
    -- merchant_id is nullable: ATM withdrawals / transfers have no merchant.
    merchant_id       VARCHAR,
    txn_timestamp     TIMESTAMP,
    amount            DECIMAL(18, 4),
    currency          VARCHAR,
    direction         VARCHAR,   -- 'debit' | 'credit'
    status            VARCHAR,   -- 'posted' | 'pending'
    raw_description   VARCHAR
);
