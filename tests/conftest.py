"""Shared pytest fixtures.

Why a conftest?
    Several tests need either a tiny set of in-memory DataFrames or a fresh
    in-memory DuckDB.  Defining them once here keeps the test files focused
    on assertions rather than setup.
"""

from __future__ import annotations

import sys
from datetime import date, datetime
from pathlib import Path

import duckdb
import pandas as pd
import pytest

# Make ``src`` importable without installing the package.
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src import load  # noqa: E402  (sys.path mutation above is intentional)


# ---------------------------------------------------------------------------
# In-memory DataFrames that mimic the raw extracts
# ---------------------------------------------------------------------------

@pytest.fixture
def df_customers_raw() -> pd.DataFrame:
    return pd.DataFrame([
        {"customer_id": "C000001", "name": "Alex Smith",
         "signup_date": date(2023, 5, 1), "home_city": "Toronto",
         "home_country": "CA"},
        {"customer_id": "C000002", "name": "Maya Patel",
         "signup_date": date(2024, 1, 15), "home_city": "Vancouver",
         "home_country": "CA"},
    ])


@pytest.fixture
def df_accounts_raw() -> pd.DataFrame:
    return pd.DataFrame([
        {"account_id": "A000001", "customer_id": "C000001",
         "account_type": "checking", "currency": "CAD",
         "open_date": date(2023, 5, 5)},
        {"account_id": "A000002", "customer_id": "C000001",
         "account_type": "savings",  "currency": "CAD",
         "open_date": date(2023, 6, 1)},
        {"account_id": "A000003", "customer_id": "C000002",
         "account_type": "credit",   "currency": "CAD",
         "open_date": date(2024, 2, 1)},
    ])


@pytest.fixture
def df_merchants_raw() -> pd.DataFrame:
    return pd.DataFrame([
        {"merchant_id": "M00001", "merchant_name": "LOBLAWS #1234",
         "category": "groceries",   "country": "ca"},
        {"merchant_id": "M00002", "merchant_name": "  STARBUCKS #5678 ",
         "category": "Restaurants", "country": "CA"},
    ])


@pytest.fixture
def df_transactions_raw() -> pd.DataFrame:
    """Raw frame with deliberate mess for the transform layer to handle.

    Includes:
      * A duplicate ``txn_id`` row that must be dropped.
      * A NULL ``merchant_id`` (ATM withdrawal).
      * Whitespace-padded / mixed-case descriptions.
      * An over-precise amount that must round to 2dp.
    """
    return pd.DataFrame([
        {"txn_id": "T000000001", "account_id": "A000001",
         "merchant_id": "M00001",
         "txn_timestamp": datetime(2025, 1, 10, 9, 30),
         "amount": 42.1234, "currency": "CAD",
         "direction": "debit", "status": "posted",
         "raw_description": "  loblaws #1234 "},
        {"txn_id": "T000000002", "account_id": "A000001",
         "merchant_id": None,
         "txn_timestamp": datetime(2025, 1, 15, 18, 0),
         "amount": 200.00, "currency": "CAD",
         "direction": "debit", "status": "posted",
         "raw_description": "ATM WITHDRAWAL  "},
        {"txn_id": "T000000003", "account_id": "A000002",
         "merchant_id": "M00002",
         "txn_timestamp": datetime(2025, 2, 2, 8, 15),
         "amount": 6.55, "currency": "CAD",
         "direction": "debit", "status": "posted",
         "raw_description": "STARBUCKS #5678"},
        # Duplicate of T000000001 — should be dropped.
        {"txn_id": "T000000001", "account_id": "A000001",
         "merchant_id": "M00001",
         "txn_timestamp": datetime(2025, 1, 10, 9, 30),
         "amount": 42.1234, "currency": "CAD",
         "direction": "debit", "status": "posted",
         "raw_description": "  loblaws #1234 "},
    ])


# ---------------------------------------------------------------------------
# Fresh in-memory warehouse for load / DQ tests
# ---------------------------------------------------------------------------

@pytest.fixture
def warehouse() -> duckdb.DuckDBPyConnection:
    """A DuckDB ``:memory:`` connection with the DDL already applied.

    The fixture takes care of teardown so tests don't have to.
    """
    conn = duckdb.connect(":memory:")
    load.apply_ddl(conn)
    try:
        yield conn
    finally:
        conn.close()
