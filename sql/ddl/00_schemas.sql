-- ---------------------------------------------------------------------------
-- 00_schemas.sql
-- Create the named schemas used by the warehouse.
--
-- Three schemas separate concerns:
--   * staging   -> raw landing zone, mirrors the CSV layout 1:1.
--   * dwh       -> conformed dimensions + fact (star schema).
--   * analytics -> presentation-layer views used by BI / SQL consumers.
--
-- Using IF NOT EXISTS makes every ETL run idempotent.
-- ---------------------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS analytics;
