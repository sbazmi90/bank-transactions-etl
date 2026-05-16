"""Extract step: read raw CSVs into pandas DataFrames.

This module owns *only* the I/O concern: reading files and returning typed
DataFrames.  All cleaning lives in ``transform.py`` so the extract step stays
trivially testable (mock the filesystem, get back a frame).

Each function returns a DataFrame with column names matching the staging
tables defined in ``sql/ddl/01_staging.sql``.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from . import config

logger = logging.getLogger(__name__)


def extract_customers(raw_dir: Path | None = None) -> pd.DataFrame:
    """Read ``customers.csv`` from the raw landing zone."""
    raw_dir = raw_dir or config.RAW_DIR
    path = raw_dir / "customers.csv"
    logger.info("Reading %s", path)
    df = pd.read_csv(path, parse_dates=["signup_date"])
    logger.info("Extracted %d customers", len(df))
    return df


def extract_accounts(raw_dir: Path | None = None) -> pd.DataFrame:
    """Read ``accounts.csv`` from the raw landing zone."""
    raw_dir = raw_dir or config.RAW_DIR
    path = raw_dir / "accounts.csv"
    logger.info("Reading %s", path)
    df = pd.read_csv(path, parse_dates=["open_date"])
    logger.info("Extracted %d accounts", len(df))
    return df


def extract_merchants(raw_dir: Path | None = None) -> pd.DataFrame:
    """Read ``merchants.csv`` from the raw landing zone."""
    raw_dir = raw_dir or config.RAW_DIR
    path = raw_dir / "merchants.csv"
    logger.info("Reading %s", path)
    df = pd.read_csv(path)
    logger.info("Extracted %d merchants", len(df))
    return df


def extract_transactions(raw_dir: Path | None = None) -> pd.DataFrame:
    """Read and concatenate every ``transactions_YYYYMM.csv`` file.

    Real ingestion pipelines often process one file at a time; here we
    concatenate for simplicity — the file volumes are small and the resulting
    DataFrame still fits comfortably in memory.  Each file is logged so the
    Airflow task log shows which monthly partitions were consumed.
    """
    raw_dir = raw_dir or config.RAW_DIR
    files = sorted(raw_dir.glob("transactions_*.csv"))
    if not files:
        raise FileNotFoundError(
            f"No transaction files found under {raw_dir}. "
            "Have you run `python -m src.generate_data` first?"
        )

    frames: list[pd.DataFrame] = []
    for f in files:
        logger.info("Reading %s", f.name)
        # ``merchant_id`` may be empty for ATM withdrawals — pandas will read
        # those as NaN, which is exactly what we want for the transform step.
        df = pd.read_csv(
            f,
            dtype={
                "txn_id": "string",
                "account_id": "string",
                "merchant_id": "string",
                "currency": "string",
                "direction": "string",
                "status": "string",
                "raw_description": "string",
            },
            parse_dates=["txn_timestamp"],
        )
        frames.append(df)

    df_all = pd.concat(frames, ignore_index=True)

    # Normalise the ``merchant_id`` column so the transform layer can rely on
    # pandas-native NA semantics regardless of how the CSV writer encoded a
    # missing value (some writers emit ``""``, others omit the field).  After
    # this step every "no merchant" row is guaranteed to be NA.
    df_all["merchant_id"] = (
        df_all["merchant_id"].where(
            df_all["merchant_id"].notna() & (df_all["merchant_id"].str.strip() != ""),
            other=pd.NA,
        )
    )

    logger.info(
        "Extracted %d total transaction rows from %d file(s)",
        len(df_all), len(files),
    )
    return df_all
