-- ---------------------------------------------------------------------------
-- 00a_drop_all.sql
-- Drop every warehouse table in reverse foreign-key order.
--
-- Why a dedicated drop file?
--   DuckDB refuses to drop a table that is referenced by another table's
--   foreign key.  Dropping in reverse dependency order avoids that error
--   on every pipeline re-run, while keeping each subsequent CREATE file
--   single-purpose and easy to read.
-- ---------------------------------------------------------------------------

-- Fact first (it references everything).
DROP TABLE IF EXISTS dwh.fact_transactions;

-- Then dimensions (no FKs among them, but order kept stable for clarity).
DROP TABLE IF EXISTS dwh.dim_date;
DROP TABLE IF EXISTS dwh.dim_merchant;
DROP TABLE IF EXISTS dwh.dim_account;
DROP TABLE IF EXISTS dwh.dim_customer;

-- Staging tables have no FK relationships, but we drop them here too so the
-- whole warehouse is in a known clean state before any CREATE statements run.
DROP TABLE IF EXISTS staging.transactions;
DROP TABLE IF EXISTS staging.merchants;
DROP TABLE IF EXISTS staging.accounts;
DROP TABLE IF EXISTS staging.customers;
