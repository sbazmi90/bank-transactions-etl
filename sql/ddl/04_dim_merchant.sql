-- ---------------------------------------------------------------------------
-- 04_dim_merchant.sql
-- Conformed merchant dimension.
--
-- A special "Unknown" row (surrogate key = 0) is loaded so transactions with
-- a NULL merchant_id (ATM withdrawals, transfers, fees) still produce a clean
-- join in the fact table.  This is a common warehouse pattern that avoids
-- LEFT JOINs in the analytics layer.
-- ---------------------------------------------------------------------------

DROP TABLE IF EXISTS dwh.dim_merchant;
CREATE TABLE dwh.dim_merchant (
    merchant_sk    BIGINT       PRIMARY KEY,
    merchant_id    VARCHAR      UNIQUE,           -- NULL only for the Unknown row
    merchant_name  VARCHAR      NOT NULL,
    category       VARCHAR      NOT NULL,
    country        VARCHAR,
    loaded_at      TIMESTAMP    DEFAULT CURRENT_TIMESTAMP
);
