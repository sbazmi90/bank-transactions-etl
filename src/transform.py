"""Transform step: clean and conform raw DataFrames.

The transform layer is where most of the "interesting" data engineering lives:
deduplication, type coercion, whitespace and casing normalisation, defensible
handling of NULLs, and the addition of an analytics-friendly ``signed_amount``
column.

Each function is **pure** — same input, same output, no side effects — so it
can be unit tested without touching the database or the filesystem.
"""

from __future__ import annotations

import logging
import re

import pandas as pd

from . import config

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

# Collapse any run of whitespace to a single space.  Card-statement descriptors
# often have stray double-spaces or trailing whitespace.
_WHITESPACE_RE = re.compile(r"\s+")


def _normalise_description(raw: str | None) -> str | None:
    """Trim, collapse whitespace, and upper-case a description string.

    Returns None for null inputs so the column stays nullable downstream.
    """
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return None
    cleaned = _WHITESPACE_RE.sub(" ", str(raw)).strip()
    return cleaned.upper() if cleaned else None


# ---------------------------------------------------------------------------
# Dimension transforms
# ---------------------------------------------------------------------------

def transform_customers(df: pd.DataFrame) -> pd.DataFrame:
    """Light cleaning + surrogate-key generation for the customer dimension.

    Surrogate keys are produced with a stable hash of the natural key so the
    same source ``customer_id`` always maps to the same ``customer_sk`` across
    runs, even if the load order changes.
    """
    out = df.copy()
    out["name"] = out["name"].str.strip()
    out["home_city"] = out["home_city"].str.strip()
    out["home_country"] = out["home_country"].str.strip().str.upper()
    out["customer_sk"] = out["customer_id"].apply(_stable_hash_int)
    cols = ["customer_sk", "customer_id", "name", "signup_date",
            "home_city", "home_country"]
    return out[cols]


def transform_accounts(
    df_accounts: pd.DataFrame,
    df_customers_dim: pd.DataFrame,
) -> pd.DataFrame:
    """Join accounts to the customer dimension to attach ``customer_sk``."""
    out = df_accounts.copy()
    out["account_type"] = out["account_type"].str.lower().str.strip()
    out["currency"] = out["currency"].str.upper().str.strip()

    # Inner join — every account must belong to a known customer.
    # The data-quality module will fail the run if any are lost here.
    merged = out.merge(
        df_customers_dim[["customer_id", "customer_sk"]],
        on="customer_id",
        how="inner",
        validate="many_to_one",
    )
    merged["account_sk"] = merged["account_id"].apply(_stable_hash_int)
    cols = ["account_sk", "account_id", "customer_sk",
            "account_type", "currency", "open_date"]
    return merged[cols]


def transform_merchants(df: pd.DataFrame) -> pd.DataFrame:
    """Clean merchant attributes and prepend the synthetic 'Unknown' row.

    The Unknown row (surrogate key 0) lets us inner-join the fact table to the
    merchant dimension even for transactions that have no merchant in the
    source data — a standard Kimball pattern.
    """
    out = df.copy()
    out["merchant_name"] = out["merchant_name"].apply(_normalise_description)
    out["category"] = out["category"].str.strip().str.title()
    out["country"] = out["country"].str.strip().str.upper()
    out["merchant_sk"] = out["merchant_id"].apply(_stable_hash_int)

    unknown_row = pd.DataFrame([{
        "merchant_sk": 0,
        "merchant_id": None,
        "merchant_name": "UNKNOWN",
        "category": "Unknown",
        "country": None,
    }])

    cols = ["merchant_sk", "merchant_id", "merchant_name", "category", "country"]
    return pd.concat([unknown_row, out[cols]], ignore_index=True)


def build_dim_date(df_txns: pd.DataFrame) -> pd.DataFrame:
    """Build a calendar dimension covering the full span of the transaction set.

    We derive the range from the data so the dimension always exactly covers
    what's in the fact table — no orphan facts, no empty dim rows.
    """
    min_d = df_txns["txn_timestamp"].dt.date.min()
    max_d = df_txns["txn_timestamp"].dt.date.max()
    # Pad by a day on each side so any timezone wobble or month-boundary
    # rounding can't produce a missing FK.
    dates = pd.date_range(
        start=pd.Timestamp(min_d) - pd.Timedelta(days=1),
        end=pd.Timestamp(max_d) + pd.Timedelta(days=1),
        freq="D",
    )
    dim = pd.DataFrame({"full_date": dates.date})
    ts = pd.to_datetime(dim["full_date"])
    dim["date_sk"] = ts.dt.strftime("%Y%m%d").astype(int)
    dim["year"] = ts.dt.year
    dim["quarter"] = ts.dt.quarter
    dim["month"] = ts.dt.month
    dim["month_name"] = ts.dt.month_name()
    dim["day"] = ts.dt.day
    # pandas weekday: Monday=0..Sunday=6  →  warehouse convention: Mon=1..Sun=7
    dim["day_of_week"] = ts.dt.weekday + 1
    dim["day_name"] = ts.dt.day_name()
    dim["is_weekend"] = dim["day_of_week"].isin([6, 7])

    cols = ["date_sk", "full_date", "year", "quarter", "month", "month_name",
            "day", "day_of_week", "day_name", "is_weekend"]
    return dim[cols]


# ---------------------------------------------------------------------------
# Fact transform
# ---------------------------------------------------------------------------

def transform_transactions(
    df_txns: pd.DataFrame,
    df_accounts_dim: pd.DataFrame,
    df_merchants_dim: pd.DataFrame,
) -> pd.DataFrame:
    """Produce the fact-table-shaped DataFrame.

    Steps:
        1. Drop exact duplicate ``txn_id`` rows (raw extracts contain some).
        2. Normalise description and direction strings.
        3. Coerce amount to two decimal places.
        4. Compute ``signed_amount``  (+ credit, − debit).
        5. Join in surrogate keys for account, merchant, and date.
    """
    out = df_txns.copy()

    # 1. Deduplicate -------------------------------------------------------
    before = len(out)
    out = out.drop_duplicates(subset=["txn_id"], keep="first").reset_index(drop=True)
    dropped = before - len(out)
    if dropped:
        logger.info("Dropped %d duplicate txn_id rows", dropped)

    # 2. Normalise strings -------------------------------------------------
    out["clean_description"] = out["raw_description"].apply(_normalise_description)
    out["direction"] = out["direction"].str.lower().str.strip()
    out["status"] = out["status"].str.lower().str.strip()
    out["currency"] = out["currency"].str.upper().str.strip()

    # Reject any rows with unknown direction/status — these would otherwise
    # break downstream analytics queries silently.
    valid_directions = {"debit", "credit"}
    valid_statuses = {"posted", "pending"}
    bad = ~out["direction"].isin(valid_directions) | ~out["status"].isin(valid_statuses)
    if bad.any():
        logger.warning("Dropping %d rows with invalid direction/status", int(bad.sum()))
        out = out.loc[~bad].reset_index(drop=True)

    # 3. Amounts -----------------------------------------------------------
    out["amount"] = out["amount"].astype(float).round(2)

    # 4. Signed amount -----------------------------------------------------
    # Negative for debits (money out), positive for credits (money in).
    sign = out["direction"].map({"debit": -1.0, "credit": 1.0})
    out["signed_amount"] = (out["amount"] * sign).round(2)

    # 5. Surrogate keys ----------------------------------------------------
    out = out.merge(
        df_accounts_dim[["account_id", "account_sk"]],
        on="account_id",
        how="inner",
        validate="many_to_one",
    )

    # Left-join the merchant dim and fall back to the Unknown surrogate (0)
    # for rows with no merchant_id.
    out = out.merge(
        df_merchants_dim[["merchant_id", "merchant_sk"]].dropna(subset=["merchant_id"]),
        on="merchant_id",
        how="left",
        validate="many_to_one",
    )
    out["merchant_sk"] = out["merchant_sk"].fillna(0).astype("int64")

    # Date SK from the transaction timestamp.
    out["date_sk"] = (
        pd.to_datetime(out["txn_timestamp"]).dt.strftime("%Y%m%d").astype(int)
    )

    cols = [
        "txn_id", "account_sk", "merchant_sk", "date_sk",
        "txn_timestamp", "amount", "signed_amount",
        "currency", "direction", "status", "clean_description",
    ]
    return out[cols]


# ---------------------------------------------------------------------------
# Private utilities
# ---------------------------------------------------------------------------

def _stable_hash_int(value: object) -> int:
    """Return a positive 63-bit integer derived from a string natural key.

    A handwritten FNV-1a hash (rather than Python's built-in ``hash``) keeps
    surrogate keys stable across processes — Python randomises its hash seed
    for security, so ``hash("C000001")`` returns different ints in different
    runs.  Stable SKs make the load step idempotent and let tests assert
    against expected values.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return 0
    data = str(value).encode("utf-8")
    h = 0xcbf29ce484222325
    for b in data:
        h ^= b
        h = (h * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
    # Keep the result in signed 63-bit range so it fits in a DuckDB BIGINT
    # without overflow.
    return h & 0x7FFFFFFFFFFFFFFF
