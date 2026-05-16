-- ---------------------------------------------------------------------------
-- 05_dim_date.sql
-- Standard calendar dimension.
--
-- Using an integer ``YYYYMMDD`` surrogate key (``date_sk``) is a classic
-- Kimball pattern: it joins faster than a DATE comparison and is human
-- readable when scanning fact rows.
--
-- The table is fully populated by the load step using a generate_series in
-- DuckDB.  Re-running the pipeline truncates and refills it.
-- ---------------------------------------------------------------------------

DROP TABLE IF EXISTS dwh.dim_date;
CREATE TABLE dwh.dim_date (
    date_sk        INTEGER      PRIMARY KEY,   -- YYYYMMDD
    full_date      DATE         NOT NULL UNIQUE,
    year           INTEGER      NOT NULL,
    quarter        INTEGER      NOT NULL,
    month          INTEGER      NOT NULL,
    month_name     VARCHAR      NOT NULL,
    day            INTEGER      NOT NULL,
    day_of_week    INTEGER      NOT NULL,       -- 1 = Monday, 7 = Sunday
    day_name       VARCHAR      NOT NULL,
    is_weekend     BOOLEAN      NOT NULL
);
