"""Plain-Python orchestrator for the ETL pipeline.

This module exposes a single ``run()`` function plus per-step functions that
the Airflow DAG (``dags/bank_transactions_dag.py``) imports.  By keeping the
orchestration logic here we get:

    * A pipeline that runs end-to-end without Airflow:
          ``python -m src.pipeline``
      ideal for tests, CI, and quick local debugging.
    * A DAG file that is a thin wrapper, easy to read and easy to maintain.

The step functions are intentionally chunky — one function per *logical*
pipeline stage — rather than one per warehouse table.  That granularity
matches what makes sense in an Airflow DAG: each step is a unit of retry.
"""

from __future__ import annotations

import logging
import sys

from . import config, data_quality, extract, generate_data, load, transform

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Individual steps — each may be wired up to its own Airflow task
# ---------------------------------------------------------------------------

def step_generate() -> dict[str, int]:
    """Create the synthetic CSV inputs (no-op if you supply your own data)."""
    return generate_data.generate_all()


def step_extract_transform_load() -> dict[str, int]:
    """End-to-end E→T→L for every table.

    Returns a dict of row counts so it shows up nicely in Airflow logs.
    """
    # --- Extract ----------------------------------------------------------
    df_customers_raw   = extract.extract_customers()
    df_accounts_raw    = extract.extract_accounts()
    df_merchants_raw   = extract.extract_merchants()
    df_transactions    = extract.extract_transactions()

    # --- Transform --------------------------------------------------------
    df_dim_customer = transform.transform_customers(df_customers_raw)
    df_dim_account  = transform.transform_accounts(df_accounts_raw, df_dim_customer)
    df_dim_merchant = transform.transform_merchants(df_merchants_raw)
    df_dim_date     = transform.build_dim_date(df_transactions)
    df_fact         = transform.transform_transactions(
        df_transactions, df_dim_account, df_dim_merchant,
    )

    # --- Load -------------------------------------------------------------
    with load.warehouse_connection() as conn:
        load.apply_ddl(conn)
        load.load_staging(
            conn,
            df_customers_raw,
            df_accounts_raw,
            df_merchants_raw,
            df_transactions,
        )
        load.load_dim_customer(conn, df_dim_customer)
        load.load_dim_account(conn, df_dim_account)
        load.load_dim_merchant(conn, df_dim_merchant)
        load.load_dim_date(conn, df_dim_date)
        load.load_fact_transactions(conn, df_fact)

    return {
        "dim_customer":      len(df_dim_customer),
        "dim_account":       len(df_dim_account),
        "dim_merchant":      len(df_dim_merchant),
        "dim_date":          len(df_dim_date),
        "fact_transactions": len(df_fact),
    }


def step_data_quality() -> None:
    """Run every DQ check; raise if any *required* check fails."""
    with load.warehouse_connection() as conn:
        report = data_quality.run_all(conn)

    if not report.passed:
        failures = "\n  - ".join(str(r) for r in report.failed_required)
        raise data_quality.DataQualityError(
            f"{len(report.failed_required)} required data-quality check(s) failed:\n  - {failures}"
        )
    logger.info(
        "All %d data-quality checks passed.", len(report.results)
    )


def step_build_analytics() -> None:
    """Create / refresh the analytics views."""
    with load.warehouse_connection() as conn:
        load.apply_analytics_views(conn)


# ---------------------------------------------------------------------------
# End-to-end entry point
# ---------------------------------------------------------------------------

def run() -> None:
    """Run every step in order.  Suitable for ``python -m src.pipeline``."""
    config.ensure_dirs()

    logger.info("=" * 60)
    logger.info("[1/4] Generating synthetic source data")
    logger.info("=" * 60)
    logger.info("%s", step_generate())

    logger.info("=" * 60)
    logger.info("[2/4] Running E-T-L into warehouse")
    logger.info("=" * 60)
    logger.info("%s", step_extract_transform_load())

    logger.info("=" * 60)
    logger.info("[3/4] Running data-quality checks")
    logger.info("=" * 60)
    step_data_quality()

    logger.info("=" * 60)
    logger.info("[4/4] Building analytics views")
    logger.info("=" * 60)
    step_build_analytics()

    logger.info("Pipeline complete. Warehouse: %s", config.WAREHOUSE_PATH)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(name)s  %(levelname)s  %(message)s",
        stream=sys.stdout,
    )
    run()
