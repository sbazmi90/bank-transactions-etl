"""Project-wide configuration.

Centralising paths and constants in one module makes it trivial to:
  * change the warehouse location (e.g. when deploying to a server),
  * keep tests deterministic (they import the same paths the pipeline uses),
  * avoid magic strings scattered across the codebase.

All paths are resolved relative to the repository root so the project runs
identically whether invoked from the CLI, pytest, or Airflow.
"""

from __future__ import annotations

import os
from pathlib import Path

# ---------------------------------------------------------------------------
# Filesystem layout
# ---------------------------------------------------------------------------

# The project root is two levels up from this file:  <repo>/src/config.py
PROJECT_ROOT: Path = Path(__file__).resolve().parents[1]

# Allow an environment variable to override the data directory.  This is useful
# when running inside Airflow / Docker, where you may want the warehouse to
# live in a mounted volume instead of the repo itself.
DATA_DIR: Path = Path(os.getenv("BANK_ETL_DATA_DIR", PROJECT_ROOT / "data"))

RAW_DIR: Path = DATA_DIR / "raw"
WAREHOUSE_DIR: Path = DATA_DIR / "warehouse"
SQL_DIR: Path = PROJECT_ROOT / "sql"
DDL_DIR: Path = SQL_DIR / "ddl"
ANALYTICS_SQL_DIR: Path = SQL_DIR / "analytics"

# The DuckDB file that backs the warehouse.  A single file is convenient for
# portfolio projects: easy to ship, inspect, and reset.
WAREHOUSE_PATH: Path = WAREHOUSE_DIR / "bank_dwh.duckdb"

# ---------------------------------------------------------------------------
# Data-generation parameters
# ---------------------------------------------------------------------------

# Seed makes the synthetic dataset reproducible across machines / CI runs.
RANDOM_SEED: int = 42

N_CUSTOMERS: int = 80
N_MERCHANTS: int = 120
# Generate twelve calendar months ending in the most recently completed month.
N_MONTHS: int = 12
# Approximate monthly transaction volume per active account.
TXNS_PER_ACCOUNT_PER_MONTH: int = 25

# Merchant categories used by the generator.  Keeping them here (rather than
# hard-coded in ``generate_data``) means tests and analytics queries can refer
# to the same canonical list.
MERCHANT_CATEGORIES: tuple[str, ...] = (
    "Groceries",
    "Restaurants",
    "Utilities",
    "Transport",
    "Entertainment",
    "Healthcare",
    "Shopping",
    "Travel",
    "Education",
    "Fees",
)

ACCOUNT_TYPES: tuple[str, ...] = ("checking", "savings", "credit")
CURRENCIES: tuple[str, ...] = ("CAD", "USD")

# ---------------------------------------------------------------------------
# Warehouse schema names
# ---------------------------------------------------------------------------

# Using named schemas (rather than the default "main") keeps the warehouse
# layout self-documenting and lets us drop / rebuild marts without touching
# the raw landing zone.
STAGING_SCHEMA: str = "staging"
WAREHOUSE_SCHEMA: str = "dwh"
ANALYTICS_SCHEMA: str = "analytics"


def ensure_dirs() -> None:
    """Create the runtime data directories if they don't already exist.

    Called by the pipeline at startup so the project works on a fresh clone
    without the user having to ``mkdir`` anything.
    """
    for path in (DATA_DIR, RAW_DIR, WAREHOUSE_DIR):
        path.mkdir(parents=True, exist_ok=True)
