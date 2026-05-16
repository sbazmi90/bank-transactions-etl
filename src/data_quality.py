"""Data-quality checks for the warehouse.

These checks are deliberately simple and "framework-free":  each check is a
plain function that queries the warehouse and returns a ``DQResult``.  The
runner aggregates results into a small report; in Airflow, a non-zero count
of failed *required* checks raises an exception and fails the task.

Design goals:
    * Easy to add a new check (one function, one line in ``run_all``).
    * Each check is independently testable with an in-memory DuckDB.
    * Distinguish ``required`` failures (fail the run) from ``warning``
      failures (log + continue).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Callable

import duckdb

logger = logging.getLogger(__name__)


@dataclass
class DQResult:
    """The outcome of a single data-quality check."""
    name: str
    passed: bool
    required: bool
    detail: str = ""

    def __str__(self) -> str:  # pragma: no cover  (cosmetic)
        flag = "PASS" if self.passed else "FAIL"
        sev = "REQ" if self.required else "WARN"
        return f"[{flag}][{sev}] {self.name}  {self.detail}"


@dataclass
class DQReport:
    """Aggregated results of a DQ run."""
    results: list[DQResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        """True iff every *required* check passed."""
        return all(r.passed for r in self.results if r.required)

    @property
    def failed_required(self) -> list[DQResult]:
        return [r for r in self.results if r.required and not r.passed]

    def add(self, result: DQResult) -> None:
        self.results.append(result)
        logger.info("%s", result)


# ---------------------------------------------------------------------------
# Individual checks
# ---------------------------------------------------------------------------

def check_row_count(
    conn: duckdb.DuckDBPyConnection,
    table: str,
    *,
    minimum: int = 1,
    required: bool = True,
) -> DQResult:
    """Fail if ``table`` has fewer than ``minimum`` rows."""
    actual = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    return DQResult(
        name=f"row_count({table}) >= {minimum}",
        passed=actual >= minimum,
        required=required,
        detail=f"actual={actual}",
    )


def check_no_nulls(
    conn: duckdb.DuckDBPyConnection,
    table: str,
    column: str,
    *,
    required: bool = True,
) -> DQResult:
    """Fail if any row in ``column`` is NULL."""
    n_nulls = conn.execute(
        f"SELECT COUNT(*) FROM {table} WHERE {column} IS NULL"
    ).fetchone()[0]
    return DQResult(
        name=f"no_nulls({table}.{column})",
        passed=n_nulls == 0,
        required=required,
        detail=f"null_count={n_nulls}",
    )


def check_unique(
    conn: duckdb.DuckDBPyConnection,
    table: str,
    column: str,
    *,
    required: bool = True,
) -> DQResult:
    """Fail if there are duplicates in ``column``."""
    n_dupes = conn.execute(
        f"""
        SELECT COUNT(*) FROM (
            SELECT {column}
            FROM {table}
            GROUP BY {column}
            HAVING COUNT(*) > 1
        ) AS duplicates
        """
    ).fetchone()[0]
    return DQResult(
        name=f"unique({table}.{column})",
        passed=n_dupes == 0,
        required=required,
        detail=f"duplicate_keys={n_dupes}",
    )


def check_referential_integrity(
    conn: duckdb.DuckDBPyConnection,
    child_table: str,
    child_column: str,
    parent_table: str,
    parent_column: str,
    *,
    required: bool = True,
) -> DQResult:
    """Fail if any child row references a missing parent key."""
    n_orphans = conn.execute(
        f"""
        SELECT COUNT(*)
        FROM {child_table} c
        LEFT JOIN {parent_table} p ON p.{parent_column} = c.{child_column}
        WHERE p.{parent_column} IS NULL
        """
    ).fetchone()[0]
    return DQResult(
        name=f"fk({child_table}.{child_column} -> {parent_table}.{parent_column})",
        passed=n_orphans == 0,
        required=required,
        detail=f"orphan_rows={n_orphans}",
    )


def check_amount_positive(
    conn: duckdb.DuckDBPyConnection,
    *,
    required: bool = True,
) -> DQResult:
    """Fail if any fact row has a non-positive ``amount`` (the magnitude).

    The ``signed_amount`` column is allowed to be negative — that encodes the
    direction — but ``amount`` itself should always be > 0.
    """
    n_bad = conn.execute(
        "SELECT COUNT(*) FROM dwh.fact_transactions WHERE amount <= 0"
    ).fetchone()[0]
    return DQResult(
        name="fact_transactions.amount > 0",
        passed=n_bad == 0,
        required=required,
        detail=f"bad_rows={n_bad}",
    )


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

# The order of checks is intentional: structural checks (row counts, unique
# keys) come first; referential integrity checks come last because they only
# make sense once the dimension tables are known to be valid.
Check = Callable[[duckdb.DuckDBPyConnection], DQResult]


def run_all(conn: duckdb.DuckDBPyConnection) -> DQReport:
    """Run every check against the populated warehouse.

    Returns a ``DQReport``; the caller decides whether to raise on failure.
    The pipeline (``src.pipeline.run``) raises so Airflow marks the task red.
    """
    report = DQReport()

    # --- Row counts -------------------------------------------------------
    report.add(check_row_count(conn, "dwh.dim_customer", minimum=1))
    report.add(check_row_count(conn, "dwh.dim_account",  minimum=1))
    report.add(check_row_count(conn, "dwh.dim_merchant", minimum=2))  # incl. Unknown
    report.add(check_row_count(conn, "dwh.dim_date",     minimum=30))
    report.add(check_row_count(conn, "dwh.fact_transactions", minimum=1))

    # --- Uniqueness of natural / surrogate keys --------------------------
    report.add(check_unique(conn, "dwh.dim_customer", "customer_id"))
    report.add(check_unique(conn, "dwh.dim_customer", "customer_sk"))
    report.add(check_unique(conn, "dwh.dim_account",  "account_id"))
    report.add(check_unique(conn, "dwh.dim_account",  "account_sk"))
    report.add(check_unique(conn, "dwh.dim_date",     "date_sk"))
    report.add(check_unique(conn, "dwh.fact_transactions", "txn_id"))

    # --- NULL checks on required columns ---------------------------------
    for col in ("customer_id", "name"):
        report.add(check_no_nulls(conn, "dwh.dim_customer", col))
    for col in ("account_id", "customer_sk", "account_type", "currency"):
        report.add(check_no_nulls(conn, "dwh.dim_account", col))
    for col in ("merchant_name", "category"):
        report.add(check_no_nulls(conn, "dwh.dim_merchant", col))
    for col in ("account_sk", "merchant_sk", "date_sk", "amount", "direction"):
        report.add(check_no_nulls(conn, "dwh.fact_transactions", col))

    # --- Referential integrity (fact → dims) -----------------------------
    report.add(check_referential_integrity(
        conn, "dwh.fact_transactions", "account_sk",
        "dwh.dim_account", "account_sk",
    ))
    report.add(check_referential_integrity(
        conn, "dwh.fact_transactions", "merchant_sk",
        "dwh.dim_merchant", "merchant_sk",
    ))
    report.add(check_referential_integrity(
        conn, "dwh.fact_transactions", "date_sk",
        "dwh.dim_date", "date_sk",
    ))
    report.add(check_referential_integrity(
        conn, "dwh.dim_account", "customer_sk",
        "dwh.dim_customer", "customer_sk",
    ))

    # --- Business rules ---------------------------------------------------
    report.add(check_amount_positive(conn))

    return report


class DataQualityError(RuntimeError):
    """Raised by the pipeline when one or more required DQ checks fail."""
