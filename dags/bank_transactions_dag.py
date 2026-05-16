"""Airflow DAG: bank_transactions_etl.

Topology:

    generate_data  ->  etl_load  ->  data_quality  ->  build_analytics

The DAG is intentionally thin — every task does nothing more than call into
``src.pipeline``.  Keeping the *logic* outside the DAG means:
    * Unit tests don't need Airflow installed (CI stays fast).
    * The same code runs from ``python -m src.pipeline`` for local debugging.
    * Swapping Airflow for Prefect / Dagster later requires only a new DAG
      file, not a rewrite of the ETL.

To run:
    1.  ``pip install -r requirements-airflow.txt``
    2.  Point ``AIRFLOW_HOME`` at this project's ``airflow_home/`` dir.
    3.  ``airflow standalone``   (or use ``airflow dags test`` for a one-off).

See the README for the full local-Airflow walkthrough.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

# When Airflow scans the dags/ folder it doesn't add the repo root to
# sys.path.  Adding it here lets ``from src import pipeline`` work without
# requiring the project to be pip-installed.
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from airflow import DAG                          # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402

from src import pipeline                          # noqa: E402

# ---------------------------------------------------------------------------
# DAG-level defaults
# ---------------------------------------------------------------------------

DEFAULT_ARGS: dict = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# ``start_date`` is set in the past so Airflow's scheduler will pick the DAG
# up immediately for a manual run.  ``catchup=False`` prevents backfilling.
with DAG(
    dag_id="bank_transactions_etl",
    description=(
        "Synthetic bank-transactions ETL: generate CSVs, load into DuckDB "
        "star schema, run data-quality checks, build analytics views."
    ),
    start_date=datetime(2025, 1, 1),
    schedule="0 6 * * *",     # daily at 06:00 (UTC by default)
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["finance", "etl", "duckdb", "portfolio"],
) as dag:

    generate_data_task = PythonOperator(
        task_id="generate_source_data",
        python_callable=pipeline.step_generate,
        doc_md=(
            "Generate the synthetic source CSVs.  In a real bank-data "
            "pipeline this task would be replaced with an SFTP-pull, "
            "S3-list, or database-extract operator."
        ),
    )

    etl_task = PythonOperator(
        task_id="extract_transform_load",
        python_callable=pipeline.step_extract_transform_load,
        doc_md=(
            "Read the raw CSVs, clean / conform them, and idempotently load "
            "the star schema (`dwh.dim_*`, `dwh.fact_transactions`)."
        ),
    )

    dq_task = PythonOperator(
        task_id="data_quality",
        python_callable=pipeline.step_data_quality,
        doc_md=(
            "Row-count, NULL, uniqueness, and referential-integrity checks "
            "across every warehouse table.  Raises if any required check "
            "fails, marking this task — and the DAG run — as failed."
        ),
    )

    analytics_task = PythonOperator(
        task_id="build_analytics_views",
        python_callable=pipeline.step_build_analytics,
        doc_md=(
            "Create / replace the analytics-layer views consumed by BI "
            "and ad-hoc SQL users."
        ),
    )

    # Dependency wiring -----------------------------------------------------
    generate_data_task >> etl_task >> dq_task >> analytics_task
