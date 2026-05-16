"""Unit tests for the data-quality checks.

The checks are deliberately small and SQL-driven, so we can test each one
against a tiny in-memory DuckDB without spinning up the full pipeline.
"""

from __future__ import annotations

import pandas as pd

from src import data_quality


# ---------------------------------------------------------------------------
# Row count
# ---------------------------------------------------------------------------

def test_row_count_pass(warehouse):
    warehouse.execute(
        "INSERT INTO dwh.dim_customer (customer_sk, customer_id, name) "
        "VALUES (1, 'C1', 'A'), (2, 'C2', 'B')"
    )
    r = data_quality.check_row_count(warehouse, "dwh.dim_customer", minimum=1)
    assert r.passed is True


def test_row_count_fail(warehouse):
    r = data_quality.check_row_count(warehouse, "dwh.dim_customer", minimum=1)
    assert r.passed is False


# ---------------------------------------------------------------------------
# Uniqueness
# ---------------------------------------------------------------------------

def test_unique_passes_on_clean_data(warehouse):
    warehouse.execute(
        "INSERT INTO dwh.dim_customer (customer_sk, customer_id, name) "
        "VALUES (1, 'C1', 'A'), (2, 'C2', 'B')"
    )
    r = data_quality.check_unique(warehouse, "dwh.dim_customer", "customer_id")
    assert r.passed is True


def test_unique_fails_on_duplicates(warehouse):
    # DuckDB's UNIQUE constraint would normally block this; the check is
    # defensive — meant to catch duplicates introduced via raw extracts before
    # they can violate the constraint.  We bypass the constraint by inserting
    # into a temp staging table instead.
    warehouse.execute(
        "CREATE TABLE staging.demo (customer_id VARCHAR)"
    )
    warehouse.execute(
        "INSERT INTO staging.demo VALUES ('C1'), ('C1'), ('C2')"
    )
    r = data_quality.check_unique(warehouse, "staging.demo", "customer_id")
    assert r.passed is False
    assert "duplicate_keys=1" in r.detail


# ---------------------------------------------------------------------------
# NULL checks
# ---------------------------------------------------------------------------

def test_no_nulls_pass(warehouse):
    warehouse.execute(
        "INSERT INTO dwh.dim_customer (customer_sk, customer_id, name) "
        "VALUES (1, 'C1', 'A')"
    )
    r = data_quality.check_no_nulls(warehouse, "dwh.dim_customer", "name")
    assert r.passed is True


def test_no_nulls_fail(warehouse):
    # name is nullable in DDL → we can insert a NULL row to test the check.
    warehouse.execute(
        "INSERT INTO dwh.dim_customer (customer_sk, customer_id, name) "
        "VALUES (1, 'C1', NULL)"
    )
    r = data_quality.check_no_nulls(warehouse, "dwh.dim_customer", "name")
    assert r.passed is False


# ---------------------------------------------------------------------------
# Referential integrity
# ---------------------------------------------------------------------------

def test_referential_integrity_pass(warehouse):
    # 1 customer, 1 account that references it.
    warehouse.execute(
        "INSERT INTO dwh.dim_customer (customer_sk, customer_id, name) "
        "VALUES (10, 'C10', 'X')"
    )
    warehouse.execute(
        "INSERT INTO dwh.dim_account "
        "(account_sk, account_id, customer_sk, account_type, currency) "
        "VALUES (100, 'A100', 10, 'checking', 'CAD')"
    )
    r = data_quality.check_referential_integrity(
        warehouse, "dwh.dim_account", "customer_sk",
        "dwh.dim_customer", "customer_sk",
    )
    assert r.passed is True


# ---------------------------------------------------------------------------
# DQ report aggregation
# ---------------------------------------------------------------------------

def test_dq_report_passed_only_considers_required():
    report = data_quality.DQReport()
    report.add(data_quality.DQResult("a", passed=True, required=True))
    report.add(data_quality.DQResult("b", passed=False, required=False))  # warning
    assert report.passed is True

    report.add(data_quality.DQResult("c", passed=False, required=True))
    assert report.passed is False
    assert len(report.failed_required) == 1
