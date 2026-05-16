"""Synthetic bank-transaction data generator.

Why synthetic?
    Real bank transactions cannot be published to a public GitHub repo for
    privacy reasons.  The generator produces realistic-looking but entirely
    fictitious data so the pipeline can be demonstrated end-to-end on any
    machine with no external dependencies.

What does it produce?
    Four logical entities, written as CSV files to ``data/raw/``:
        1. ``customers.csv``     — one row per customer.
        2. ``accounts.csv``      — 1-3 accounts per customer.
        3. ``merchants.csv``     — fictitious merchant directory.
        4. ``transactions_YYYYMM.csv`` — twelve monthly files of transactions.

Realistic "dirty" features intentionally included so the transform layer has
something to actually do:
    * Inconsistent whitespace / casing in merchant descriptions.
    * Some transactions have a NULL ``merchant_id`` (e.g. ATM withdrawals).
    * Amounts have over-precise decimals.
    * A handful of duplicate transaction rows per month (must be deduped).
    * A few rows with negative amounts mixed with the ``direction`` column.

The generator is deterministic given a fixed random seed (see ``config.py``).
"""

from __future__ import annotations

import csv
import logging
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

from . import config

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Reference data: first/last name pools and merchant name fragments.
# Keeping these as module-level constants (rather than reading from disk) keeps
# the generator a single dependency-free file.
# ---------------------------------------------------------------------------

FIRST_NAMES = [
    "Alex", "Maya", "Liam", "Noor", "Wei", "Sofia", "Daniel", "Aisha", "Owen",
    "Priya", "Hugo", "Yui", "Jamal", "Anika", "Leo", "Sara", "Diego", "Fatima",
    "Henrik", "Ines", "Kenji", "Lara", "Mateo", "Nadia", "Omar", "Petra",
]

LAST_NAMES = [
    "Smith", "Patel", "Chen", "Garcia", "Khan", "Singh", "Nguyen", "Brown",
    "Rossi", "Hassan", "Ivanov", "Tanaka", "Silva", "Kowalski", "Martin",
    "Wang", "Lopez", "Andersen", "OConnor", "Dubois",
]

CITIES = [
    ("Toronto", "CA"), ("Montreal", "CA"), ("Vancouver", "CA"),
    ("New York", "US"), ("San Francisco", "US"), ("Chicago", "US"),
    ("London", "GB"), ("Berlin", "DE"), ("Tokyo", "JP"),
]

# Merchant name templates per category — picked to look like real card
# statements ("WALMART #2143", "TIM HORTONS 0421", etc.).
MERCHANT_TEMPLATES: dict[str, list[str]] = {
    "Groceries":     ["LOBLAWS", "METRO", "SOBEYS", "WHOLE FOODS", "COSTCO"],
    "Restaurants":   ["TIM HORTONS", "STARBUCKS", "MCDONALDS", "CHIPOTLE", "PIZZA HUT"],
    "Utilities":     ["BELL CANADA", "ROGERS", "HYDRO ONE", "ENBRIDGE"],
    "Transport":     ["UBER", "LYFT", "GO TRANSIT", "PETRO CANADA", "SHELL"],
    "Entertainment": ["NETFLIX", "SPOTIFY", "CINEPLEX", "STEAM", "DISNEY+"],
    "Healthcare":    ["SHOPPERS DRUG MART", "REXALL", "DENTAL CLINIC"],
    "Shopping":      ["AMAZON", "BEST BUY", "IKEA", "ZARA", "WALMART"],
    "Travel":        ["AIR CANADA", "WESTJET", "EXPEDIA", "MARRIOTT", "AIRBNB"],
    "Education":     ["COURSERA", "UDEMY", "UNIVERSITY BOOKSTORE"],
    "Fees":          ["BANK FEE", "OVERDRAFT FEE", "ATM FEE"],
}


# ---------------------------------------------------------------------------
# Helper dataclasses — used internally; never written to disk directly.
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Customer:
    customer_id: str
    name: str
    signup_date: date
    home_city: str
    home_country: str


@dataclass(frozen=True)
class Account:
    account_id: str
    customer_id: str
    account_type: str
    currency: str
    open_date: date


@dataclass(frozen=True)
class Merchant:
    merchant_id: str
    merchant_name: str
    category: str
    country: str


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------

def _generate_customers(rng: random.Random, n: int) -> list[Customer]:
    """Build ``n`` fictitious customers with stable IDs of the form ``C000001``."""
    customers: list[Customer] = []
    for i in range(1, n + 1):
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        city, country = rng.choice(CITIES)
        # Signup dates spread over the last ~5 years.
        signup = date.today() - timedelta(days=rng.randint(30, 5 * 365))
        customers.append(
            Customer(
                customer_id=f"C{i:06d}",
                name=f"{first} {last}",
                signup_date=signup,
                home_city=city,
                home_country=country,
            )
        )
    return customers


def _generate_accounts(
    rng: random.Random, customers: list[Customer]
) -> list[Account]:
    """One to three accounts per customer.  Account IDs are ``A000001``-style."""
    accounts: list[Account] = []
    next_id = 1
    for cust in customers:
        # Every customer has a checking account; some also have savings/credit.
        types = ["checking"]
        if rng.random() < 0.70:
            types.append("savings")
        if rng.random() < 0.45:
            types.append("credit")
        for t in types:
            # Accounts open on or after the customer's signup date.
            days_after = rng.randint(0, 365)
            open_date = min(cust.signup_date + timedelta(days=days_after), date.today())
            # Currency follows the customer's home country (rough heuristic).
            currency = "USD" if cust.home_country == "US" else "CAD"
            accounts.append(
                Account(
                    account_id=f"A{next_id:06d}",
                    customer_id=cust.customer_id,
                    account_type=t,
                    currency=currency,
                    open_date=open_date,
                )
            )
            next_id += 1
    return accounts


def _generate_merchants(rng: random.Random, n: int) -> list[Merchant]:
    """Generate ``n`` merchants by sampling from the per-category templates.

    A trailing 4-digit "store number" is appended to mimic real card-statement
    descriptors (e.g. ``"WALMART #4218"``).
    """
    merchants: list[Merchant] = []
    categories = list(MERCHANT_TEMPLATES.keys())
    for i in range(1, n + 1):
        category = rng.choice(categories)
        base = rng.choice(MERCHANT_TEMPLATES[category])
        store_no = rng.randint(1000, 9999)
        country = rng.choice(["CA", "US"])
        merchants.append(
            Merchant(
                merchant_id=f"M{i:05d}",
                merchant_name=f"{base} #{store_no}",
                category=category,
                country=country,
            )
        )
    return merchants


def _month_starts(n_months: int) -> list[date]:
    """Return the first day of each of the last ``n_months`` completed months.

    The current (in-progress) month is excluded so the dataset doesn't end on a
    partial period — analysts care about complete months.
    """
    today = date.today()
    # First day of the current month — our exclusive upper bound.
    cursor = date(today.year, today.month, 1)
    starts: list[date] = []
    for _ in range(n_months):
        # Step back one month.
        if cursor.month == 1:
            cursor = date(cursor.year - 1, 12, 1)
        else:
            cursor = date(cursor.year, cursor.month - 1, 1)
        starts.append(cursor)
    return list(reversed(starts))


def _generate_transactions_for_month(
    rng: random.Random,
    month_start: date,
    accounts: list[Account],
    merchants: list[Merchant],
    next_txn_seq: int,
) -> tuple[list[dict], int]:
    """Produce one month's worth of transaction rows.

    The function returns a list of dict rows (ready to write with ``csv.DictWriter``)
    and the next transaction-sequence number so the caller can keep IDs globally
    unique across months.
    """
    rows: list[dict] = []
    # Number of days in this month — used as the upper bound for the day offset.
    if month_start.month == 12:
        next_month = date(month_start.year + 1, 1, 1)
    else:
        next_month = date(month_start.year, month_start.month + 1, 1)
    days_in_month = (next_month - month_start).days

    for account in accounts:
        # Some accounts are inactive in a given month — skip 10% of the time.
        if rng.random() < 0.10:
            continue
        # Number of transactions for this account this month is centred on the
        # configured average with a bit of jitter.
        n_txns = max(
            1,
            int(rng.gauss(config.TXNS_PER_ACCOUNT_PER_MONTH, 5)),
        )
        for _ in range(n_txns):
            day_offset = rng.randint(0, days_in_month - 1)
            hour = rng.randint(0, 23)
            minute = rng.randint(0, 59)
            ts = datetime.combine(
                month_start + timedelta(days=day_offset),
                datetime.min.time(),
            ).replace(hour=hour, minute=minute)

            # 5% of transactions have no merchant (cash withdrawals, transfers).
            if rng.random() < 0.05:
                merchant_id: str | None = None
                # Use a deliberately messy raw description for the transform
                # layer to handle.
                raw_description = rng.choice([
                    "ATM WITHDRAWAL   ",
                    "atm withdrawal",
                    "Transfer to acct",
                    " INTERAC E-TRANSFER ",
                ])
            else:
                merchant = rng.choice(merchants)
                merchant_id = merchant.merchant_id
                # Vary capitalisation / whitespace deliberately.
                raw_description = rng.choice([
                    merchant.merchant_name,
                    f"  {merchant.merchant_name}  ",
                    merchant.merchant_name.title(),
                    merchant.merchant_name.lower(),
                ])

            # Amount: log-normal-ish distribution so most spending is small but
            # there's an occasional large purchase.
            amount = round(abs(rng.lognormvariate(2.5, 1.1)), 4)

            # Direction: most transactions are debits; salary credits happen
            # roughly once per month per checking account.
            if account.account_type == "checking" and rng.random() < 0.02:
                direction = "credit"
                amount = round(abs(rng.gauss(3000, 800)), 2)
                raw_description = "PAYROLL DEPOSIT"
                merchant_id = None
            else:
                direction = "debit"

            status = "posted" if rng.random() < 0.97 else "pending"

            rows.append({
                "txn_id": f"T{next_txn_seq:09d}",
                "account_id": account.account_id,
                "merchant_id": merchant_id if merchant_id is not None else "",
                "txn_timestamp": ts.isoformat(timespec="seconds"),
                "amount": f"{amount}",
                "currency": account.currency,
                "direction": direction,
                "status": status,
                "raw_description": raw_description,
            })
            next_txn_seq += 1

    # Inject ~0.5% duplicate rows — the deduplication logic in transform.py
    # is expected to remove these.
    n_dupes = max(1, len(rows) // 200)
    for _ in range(n_dupes):
        rows.append(dict(rng.choice(rows)))

    # Shuffle so duplicates and orderings look organic (raw extracts are rarely
    # perfectly chronological).
    rng.shuffle(rows)
    return rows, next_txn_seq


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def _write_csv(path: Path, rows: list[dict], fieldnames: list[str]) -> None:
    """Write ``rows`` to ``path`` using a stable column order."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def generate_all() -> dict[str, int]:
    """Generate the full synthetic dataset and write it to ``config.RAW_DIR``.

    Returns a small dict of row counts so callers (and the Airflow task log)
    can show what was produced.
    """
    config.ensure_dirs()
    rng = random.Random(config.RANDOM_SEED)

    # 1. Customers, accounts, merchants ------------------------------------
    customers = _generate_customers(rng, config.N_CUSTOMERS)
    accounts = _generate_accounts(rng, customers)
    merchants = _generate_merchants(rng, config.N_MERCHANTS)

    _write_csv(
        config.RAW_DIR / "customers.csv",
        [
            {
                "customer_id": c.customer_id,
                "name": c.name,
                "signup_date": c.signup_date.isoformat(),
                "home_city": c.home_city,
                "home_country": c.home_country,
            }
            for c in customers
        ],
        ["customer_id", "name", "signup_date", "home_city", "home_country"],
    )

    _write_csv(
        config.RAW_DIR / "accounts.csv",
        [
            {
                "account_id": a.account_id,
                "customer_id": a.customer_id,
                "account_type": a.account_type,
                "currency": a.currency,
                "open_date": a.open_date.isoformat(),
            }
            for a in accounts
        ],
        ["account_id", "customer_id", "account_type", "currency", "open_date"],
    )

    _write_csv(
        config.RAW_DIR / "merchants.csv",
        [
            {
                "merchant_id": m.merchant_id,
                "merchant_name": m.merchant_name,
                "category": m.category,
                "country": m.country,
            }
            for m in merchants
        ],
        ["merchant_id", "merchant_name", "category", "country"],
    )

    # 2. Monthly transaction files ----------------------------------------
    total_txns = 0
    next_seq = 1
    for month_start in _month_starts(config.N_MONTHS):
        rows, next_seq = _generate_transactions_for_month(
            rng, month_start, accounts, merchants, next_seq
        )
        filename = f"transactions_{month_start.year:04d}{month_start.month:02d}.csv"
        _write_csv(
            config.RAW_DIR / filename,
            rows,
            [
                "txn_id", "account_id", "merchant_id", "txn_timestamp",
                "amount", "currency", "direction", "status", "raw_description",
            ],
        )
        total_txns += len(rows)
        logger.info("Wrote %d rows to %s", len(rows), filename)

    summary = {
        "customers": len(customers),
        "accounts": len(accounts),
        "merchants": len(merchants),
        "transactions": total_txns,
    }
    logger.info("Synthetic data generation complete: %s", summary)
    return summary


if __name__ == "__main__":
    # Allow ``python -m src.generate_data`` for ad-hoc regeneration.
    logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(message)s")
    print(generate_all())
