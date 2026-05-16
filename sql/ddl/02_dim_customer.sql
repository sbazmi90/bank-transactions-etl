-- ---------------------------------------------------------------------------
-- 02_dim_customer.sql
-- Conformed customer dimension.
--
-- ``customer_sk`` is a surrogate key generated from a hash of the natural key.
-- Surrogate keys decouple the warehouse from upstream identifier changes and
-- make joins with the fact table cheap.
--
-- This is a Type-1 (overwrite) dimension: we only keep the current attribute
-- values.  Historical tracking (SCD Type 2) would be a natural extension.
-- ---------------------------------------------------------------------------

DROP TABLE IF EXISTS dwh.dim_customer;
CREATE TABLE dwh.dim_customer (
    customer_sk    BIGINT       PRIMARY KEY,
    customer_id    VARCHAR      NOT NULL UNIQUE,
    name           VARCHAR,
    signup_date    DATE,
    home_city      VARCHAR,
    home_country   VARCHAR,
    loaded_at      TIMESTAMP    DEFAULT CURRENT_TIMESTAMP
);
