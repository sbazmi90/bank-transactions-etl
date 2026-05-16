"""Load step: write the conformed DataFrames into the DuckDB warehouse.

Why DuckDB?
    * Single-file warehouse — trivial to ship in a portfolio repo.
    * Fully ACID, real SQL, supports schemas / views / window functions.
    * The Python API accepts pandas DataFrames natively, which keeps the
      load code short and readable.

Idempotency:
    Every load is implemented as DELETE-then-INSERT inside an explicit
    transaction.  Re-running the pipeline therefore produces the same final
    state whether the warehouse was empty or already populated — a property
    that matters when an Airflow DAG retries a failed task.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import duckdb
import pandas as pd

from . import config

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Connection helpers
# ---------------------------------------------------------------------------

@contextmanager
def warehouse_connection(
    db_path: Path | None = None,
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Yield a DuckDB connection scoped to a ``with`` block.

    The context manager guarantees the connection is closed on exit even if
    the caller raises — important for tests, which open and close many
    short-lived DBs.
    """
    db_path = db_path or config.WAREHOUSE_PATH
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path))
    try:
        yield conn
    finally:
        conn.close()


def _run_sql_file(conn: duckdb.DuckDBPyConnection, path: Path) -> None:
    """Execute every statement in a ``.sql`` file."""
    logger.info("Executing %s", path.name)
    sql = path.read_text(encoding="utf-8")
    # ``conn.execute`` accepts a multi-statement script.
    conn.execute(sql)


def apply_ddl(conn: duckdb.DuckDBPyConnection, ddl_dir: Path | None = None) -> None:
    """Apply every DDL script in lexical order (00_, 01_, 02_, ...)."""
    ddl_dir = ddl_dir or config.DDL_DIR
    for sql_file in sorted(ddl_dir.glob("*.sql")):
        _run_sql_file(conn, sql_file)


def apply_analytics_views(
    conn: duckdb.DuckDBPyConnection, sql_dir: Path | None = None
) -> None:
    """Create / replace every analytics view."""
    sql_dir = sql_dir or config.ANALYTICS_SQL_DIR
    for sql_file in sorted(sql_dir.glob("*.sql")):
        _run_sql_file(conn, sql_file)


# ---------------------------------------------------------------------------
# Load functions — one per logical target table
# ---------------------------------------------------------------------------

def _replace_table(
    conn: duckdb.DuckDBPyConnection,
    schema: str,
    table: str,
    df: pd.DataFrame,
) -> int:
    """Idempotently replace ``schema.table`` with the contents of ``df``.

    DuckDB lets us register a DataFrame as a view, then DELETE + INSERT in a
    single transaction.  We deliberately don't use ``CREATE OR REPLACE TABLE``
    because that would drop FK metadata and existing privileges.

    Returns the number of rows loaded so the caller can log it.
    """
    fq = f"{schema}.{table}"
    # Register the DataFrame under a temp name so we can reference it from SQL.
    view_name = f"_load_{table}"
    conn.register(view_name, df)
    # Use an explicit column list because the target tables have additional
    # columns with DEFAULTs (e.g. ``loaded_at``) that we want DuckDB to fill
    # in.  ``SELECT *`` would otherwise produce a column-count mismatch.
    col_list = ", ".join(df.columns)
    try:
        conn.execute("BEGIN")
        conn.execute(f"DELETE FROM {fq}")
        conn.execute(
            f"INSERT INTO {fq} ({col_list}) SELECT {col_list} FROM {view_name}"
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.unregister(view_name)
    logger.info("Loaded %d rows into %s", len(df), fq)
    return len(df)


def load_staging(
    conn: duckdb.DuckDBPyConnection,
    customers: pd.DataFrame,
    accounts: pd.DataFrame,
    merchants: pd.DataFrame,
    transactions: pd.DataFrame,
) -> None:
    """Drop+recreate staging tables and load the raw frames.

    Staging is rebuilt every run (DDL has DROP TABLE), so we use plain
    INSERTs here rather than the DELETE/INSERT pattern used for dwh tables.
    """
    for table, frame in (
        ("customers", customers),
        ("accounts", accounts),
        ("merchants", merchants),
        ("transactions", transactions),
    ):
        view_name = f"_stage_{table}"
        conn.register(view_name, frame)
        try:
            conn.execute(f"INSERT INTO staging.{table} SELECT * FROM {view_name}")
        finally:
            conn.unregister(view_name)
        logger.info("Loaded %d rows into staging.%s", len(frame), table)


def load_dim_customer(conn: duckdb.DuckDBPyConnection, df: pd.DataFrame) -> int:
    """Load the customer dimension idempotently."""
    # The DDL adds a default for ``loaded_at`` so we drop it from the frame
    # to let DuckDB populate it.  Doing this in code (rather than including
    # the column in the DataFrame) keeps the load timestamp accurate.
    cols = ["customer_sk", "customer_id", "name", "signup_date",
            "home_city", "home_country"]
    return _replace_table(conn, "dwh", "dim_customer", df[cols])


def load_dim_account(conn: duckdb.DuckDBPyConnection, df: pd.DataFrame) -> int:
    cols = ["account_sk", "account_id", "customer_sk",
            "account_type", "currency", "open_date"]
    return _replace_table(conn, "dwh", "dim_account", df[cols])


def load_dim_merchant(conn: duckdb.DuckDBPyConnection, df: pd.DataFrame) -> int:
    cols = ["merchant_sk", "merchant_id", "merchant_name", "category", "country"]
    return _replace_table(conn, "dwh", "dim_merchant", df[cols])


def load_dim_date(conn: duckdb.DuckDBPyConnection, df: pd.DataFrame) -> int:
    cols = ["date_sk", "full_date", "year", "quarter", "month", "month_name",
            "day", "day_of_week", "day_name", "is_weekend"]
    return _replace_table(conn, "dwh", "dim_date", df[cols])


def load_fact_transactions(conn: duckdb.DuckDBPyConnection, df: pd.DataFrame) -> int:
    cols = [
        "txn_id", "account_sk", "merchant_sk", "date_sk",
        "txn_timestamp", "amount", "signed_amount",
        "currency", "direction", "status", "clean_description",
    ]
    return _replace_table(conn, "dwh", "fact_transactions", df[cols])
