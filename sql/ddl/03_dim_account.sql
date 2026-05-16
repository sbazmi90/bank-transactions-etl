-- ---------------------------------------------------------------------------
-- 03_dim_account.sql
-- Conformed account dimension.
--
-- Each account references exactly one customer.  We denormalise a couple of
-- customer attributes onto the account row (home_country) only where the
-- analytics layer joins them frequently — for portfolio simplicity we keep
-- this dimension clean and require a join to dim_customer for the rest.
-- ---------------------------------------------------------------------------

DROP TABLE IF EXISTS dwh.dim_account;
CREATE TABLE dwh.dim_account (
    account_sk     BIGINT       PRIMARY KEY,
    account_id     VARCHAR      NOT NULL UNIQUE,
    customer_sk    BIGINT       NOT NULL REFERENCES dwh.dim_customer(customer_sk),
    account_type   VARCHAR      NOT NULL,
    currency       VARCHAR      NOT NULL,
    open_date      DATE,
    loaded_at      TIMESTAMP    DEFAULT CURRENT_TIMESTAMP
);
