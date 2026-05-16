"""Unit tests for the transform layer.

The transform layer is the most logic-dense part of the pipeline, so it gets
the most test coverage:  deduplication, signed-amount calculation, NULL
handling, and surrogate-key stability.
"""

from __future__ import annotations

import pandas as pd

from src import transform


# ---------------------------------------------------------------------------
# Customer / account / merchant dimensions
# ---------------------------------------------------------------------------

def test_transform_customers_adds_surrogate_key(df_customers_raw):
    dim = transform.transform_customers(df_customers_raw)
    # Surrogate key column exists, is unique, and non-null.
    assert "customer_sk" in dim.columns
    assert dim["customer_sk"].is_unique
    assert dim["customer_sk"].notna().all()
    # Original natural key is preserved.
    assert set(dim["customer_id"]) == set(df_customers_raw["customer_id"])


def test_transform_accounts_joins_to_customer_sk(df_customers_raw, df_accounts_raw):
    dim_cust = transform.transform_customers(df_customers_raw)
    dim_acct = transform.transform_accounts(df_accounts_raw, dim_cust)

    assert len(dim_acct) == len(df_accounts_raw)
    assert dim_acct["customer_sk"].notna().all()
    # Each account's customer_sk must exist in the customer dim.
    assert set(dim_acct["customer_sk"]).issubset(set(dim_cust["customer_sk"]))


def test_transform_merchants_prepends_unknown_row(df_merchants_raw):
    dim = transform.transform_merchants(df_merchants_raw)
    # Unknown row has surrogate key 0 and is exactly one row.
    unknown = dim[dim["merchant_sk"] == 0]
    assert len(unknown) == 1
    assert unknown.iloc[0]["merchant_name"] == "UNKNOWN"
    # Categories are title-cased.
    assert (dim["category"] != "groceries").all()
    assert "Groceries" in dim["category"].values


# ---------------------------------------------------------------------------
# Fact transforms
# ---------------------------------------------------------------------------

def test_transform_transactions_dedupes(
    df_customers_raw, df_accounts_raw, df_merchants_raw, df_transactions_raw,
):
    """The raw fixture has 4 rows but only 3 distinct txn_ids."""
    dim_cust  = transform.transform_customers(df_customers_raw)
    dim_acct  = transform.transform_accounts(df_accounts_raw, dim_cust)
    dim_merch = transform.transform_merchants(df_merchants_raw)

    fact = transform.transform_transactions(
        df_transactions_raw, dim_acct, dim_merch,
    )
    assert len(fact) == 3
    assert fact["txn_id"].is_unique


def test_transform_transactions_signed_amount(
    df_customers_raw, df_accounts_raw, df_merchants_raw, df_transactions_raw,
):
    """Debits should be negative, credits should be positive."""
    dim_cust  = transform.transform_customers(df_customers_raw)
    dim_acct  = transform.transform_accounts(df_accounts_raw, dim_cust)
    dim_merch = transform.transform_merchants(df_merchants_raw)

    fact = transform.transform_transactions(
        df_transactions_raw, dim_acct, dim_merch,
    )
    debits = fact[fact["direction"] == "debit"]
    assert (debits["signed_amount"] < 0).all()
    # Magnitude of signed_amount equals amount.
    assert (debits["signed_amount"].abs().round(2) == debits["amount"]).all()


def test_transform_transactions_null_merchant_maps_to_unknown(
    df_customers_raw, df_accounts_raw, df_merchants_raw, df_transactions_raw,
):
    """Rows with no merchant_id must point at the Unknown merchant (SK=0)."""
    dim_cust  = transform.transform_customers(df_customers_raw)
    dim_acct  = transform.transform_accounts(df_accounts_raw, dim_cust)
    dim_merch = transform.transform_merchants(df_merchants_raw)

    fact = transform.transform_transactions(
        df_transactions_raw, dim_acct, dim_merch,
    )
    atm = fact[fact["txn_id"] == "T000000002"]
    assert len(atm) == 1
    assert atm.iloc[0]["merchant_sk"] == 0


def test_transform_transactions_amount_rounded_to_2dp(
    df_customers_raw, df_accounts_raw, df_merchants_raw, df_transactions_raw,
):
    dim_cust  = transform.transform_customers(df_customers_raw)
    dim_acct  = transform.transform_accounts(df_accounts_raw, dim_cust)
    dim_merch = transform.transform_merchants(df_merchants_raw)

    fact = transform.transform_transactions(
        df_transactions_raw, dim_acct, dim_merch,
    )
    # 42.1234 -> 42.12
    row = fact[fact["txn_id"] == "T000000001"].iloc[0]
    assert row["amount"] == 42.12


def test_transform_transactions_description_normalised(
    df_customers_raw, df_accounts_raw, df_merchants_raw, df_transactions_raw,
):
    dim_cust  = transform.transform_customers(df_customers_raw)
    dim_acct  = transform.transform_accounts(df_accounts_raw, dim_cust)
    dim_merch = transform.transform_merchants(df_merchants_raw)

    fact = transform.transform_transactions(
        df_transactions_raw, dim_acct, dim_merch,
    )
    # "  loblaws #1234 " -> "LOBLAWS #1234"
    row = fact[fact["txn_id"] == "T000000001"].iloc[0]
    assert row["clean_description"] == "LOBLAWS #1234"


# ---------------------------------------------------------------------------
# Date dimension
# ---------------------------------------------------------------------------

def test_build_dim_date_covers_full_range():
    df = pd.DataFrame({
        "txn_timestamp": pd.to_datetime(
            ["2025-01-01", "2025-02-28", "2025-03-15"]
        ),
    })
    dim = transform.build_dim_date(df)
    # Min/max dates from the input must be present.
    assert dim["full_date"].min().strftime("%Y-%m-%d") <= "2025-01-01"
    assert dim["full_date"].max().strftime("%Y-%m-%d") >= "2025-03-15"
    # date_sk format: YYYYMMDD
    assert (dim["date_sk"] >= 20241231).all()
    # is_weekend is correct for a known date (2025-01-04 = Saturday).
    sat = dim[dim["date_sk"] == 20250104].iloc[0]
    assert bool(sat["is_weekend"]) is True


# ---------------------------------------------------------------------------
# Stable hash
# ---------------------------------------------------------------------------

def test_stable_hash_is_deterministic():
    """The hash must produce the same value in different runs."""
    assert transform._stable_hash_int("C000001") == transform._stable_hash_int("C000001")
    assert transform._stable_hash_int("A000001") != transform._stable_hash_int("A000002")


def test_stable_hash_handles_null():
    assert transform._stable_hash_int(None) == 0
