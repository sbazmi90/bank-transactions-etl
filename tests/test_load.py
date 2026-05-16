"""Unit tests for the load layer.

These tests focus on the contract that matters most for an Airflow pipeline:
**idempotency**.  Running the same load twice must leave the warehouse in the
same state.  If that ever regresses, retries will silently corrupt the data.
"""

from __future__ import annotations

import pandas as pd

from src import load


def _customer_df() -> pd.DataFrame:
    return pd.DataFrame([
        {"customer_sk": 1, "customer_id": "C1", "name": "Alpha",
         "signup_date": "2024-01-01", "home_city": "Toronto",
         "home_country": "CA"},
        {"customer_sk": 2, "customer_id": "C2", "name": "Beta",
         "signup_date": "2024-02-01", "home_city": "Montreal",
         "home_country": "CA"},
    ])


def test_load_dim_customer_writes_rows(warehouse):
    n = load.load_dim_customer(warehouse, _customer_df())
    assert n == 2
    rows = warehouse.execute(
        "SELECT COUNT(*) FROM dwh.dim_customer"
    ).fetchone()[0]
    assert rows == 2


def test_load_dim_customer_is_idempotent(warehouse):
    """Loading the same DataFrame twice must not duplicate rows."""
    df = _customer_df()
    load.load_dim_customer(warehouse, df)
    load.load_dim_customer(warehouse, df)
    rows = warehouse.execute(
        "SELECT COUNT(*) FROM dwh.dim_customer"
    ).fetchone()[0]
    assert rows == 2


def test_load_dim_customer_replaces_existing_rows(warehouse):
    """A second load with different content fully replaces the first."""
    load.load_dim_customer(warehouse, _customer_df())

    new_df = pd.DataFrame([
        {"customer_sk": 99, "customer_id": "C99", "name": "Gamma",
         "signup_date": "2025-01-01", "home_city": "Vancouver",
         "home_country": "CA"},
    ])
    load.load_dim_customer(warehouse, new_df)

    rows = warehouse.execute(
        "SELECT customer_id FROM dwh.dim_customer"
    ).fetchall()
    assert rows == [("C99",)]
