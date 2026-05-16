# Bank Transactions ETL

An end-to-end **data engineering** pipeline that ingests raw bank-transaction
CSVs, loads them into a **star-schema warehouse** (DuckDB), runs
**data-quality checks**, and exposes ready-to-query **analytics views** — all
orchestrated by an **Airflow DAG**.

The pipeline is also runnable as plain Python (`python -m src.pipeline`) so
you can demo it on any machine in under a minute, with or without Airflow
installed.

> **Status:** synthetic data (real bank transactions are private). The
> generator produces deterministic, realistically messy CSVs so the cleaning
> / DQ logic has something to actually do.

---

## This project


1. Move data from a raw landing zone into a modelled warehouse.
2. Make that movement *idempotent* and *observable*.
3. Defend the data with quality checks before it reaches an analyst.
4. Express the modelling layer in proper SQL (DDL + analytics views).
5. Wire the whole thing into a real orchestrator.

This repo demonstrates all five in a single small project.

---

## Architecture

```
                    ┌────────────────────┐
                    │ data/raw/*.csv     │   ← synthetic source files
                    └─────────┬──────────┘
                              │  extract
                              ▼
                    ┌────────────────────┐
                    │ staging.*          │   1:1 mirror of raw CSVs
                    └─────────┬──────────┘
                              │  transform  (dedupe, normalise, sk-gen)
                              ▼
        ┌────────────────────────────────────────────┐
        │  dwh.dim_customer  dwh.dim_account         │
        │  dwh.dim_merchant  dwh.dim_date            │  ← star schema
        │  dwh.fact_transactions                     │
        └────────────────────┬───────────────────────┘
                             │  data-quality checks
                             ▼
        ┌────────────────────────────────────────────┐
        │  analytics.monthly_spending_by_category    │
        │  analytics.top_merchants                   │  ← presentation
        │  analytics.account_cashflow                │
        │  analytics.daily_transaction_volume        │
        └────────────────────────────────────────────┘
```

**Orchestration**: Airflow DAG `bank_transactions_etl`

```
generate_source_data → extract_transform_load → data_quality → build_analytics_views
```

---

## Quickstart

### Option 1 — Plain Python (≈ 30 seconds, no Airflow)

```bash
git clone <this-repo>
cd bank-transactions-etl

python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Run the whole pipeline end-to-end:
python -m src.pipeline

# Optional: run the test suite
pytest -v
```

The warehouse will be created at `data/warehouse/bank_dwh.duckdb`. Query it
with the DuckDB CLI:

```bash
duckdb data/warehouse/bank_dwh.duckdb \
  -c "SELECT * FROM analytics.monthly_spending_by_category LIMIT 10;"
```

### Option 2 — With Airflow

```bash
# 1. Install Airflow with the constraints file matching your Python version.
AIRFLOW_VERSION=2.9.2
PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINTS}"
pip install -r requirements-airflow.txt

# 2. Point Airflow at this project's dags/ folder and launch standalone.
make airflow-run
# UI: http://localhost:8080  (login printed in the terminal on first start)
```

In the UI, unpause `bank_transactions_etl` and trigger a run; the DAG runs
all four steps in order.

---

## Data model

```
            ┌─────────────────┐         ┌──────────────────┐
            │ dim_customer    │         │ dim_merchant     │
            │─────────────────│         │──────────────────│
            │ customer_sk PK  │         │ merchant_sk PK   │
            │ customer_id NK  │         │ merchant_id NK   │
            │ name            │         │ merchant_name    │
            │ home_city       │         │ category         │
            │ home_country    │         │ country          │
            └────────┬────────┘         └────────┬─────────┘
                     │                           │
                     │ 1:N                       │ 1:N
                     ▼                           ▼
            ┌─────────────────┐         ┌──────────────────┐
            │ dim_account     │         │  dim_date        │
            │─────────────────│         │──────────────────│
            │ account_sk PK   │         │ date_sk PK       │
            │ account_id NK   │         │ full_date        │
            │ customer_sk FK  │         │ year/month/...   │
            │ account_type    │         │ is_weekend       │
            │ currency        │         └────────┬─────────┘
            └────────┬────────┘                  │
                     │                           │
                     │           ┌───────────────┘
                     ▼           ▼
                  ┌──────────────────────────────┐
                  │ fact_transactions            │
                  │──────────────────────────────│
                  │ txn_id PK                    │
                  │ account_sk FK                │
                  │ merchant_sk FK               │
                  │ date_sk FK                   │
                  │ txn_timestamp                │
                  │ amount, signed_amount        │
                  │ currency, direction, status  │
                  │ clean_description            │
                  └──────────────────────────────┘
```

Notes:

- Surrogate keys (`*_sk`) are generated from a stable FNV-1a hash of the
  natural key, so re-running the pipeline produces the same SKs every time.
- `dim_merchant` includes a special **"Unknown"** row (sk = 0) so
  transactions with no merchant (ATM withdrawals, transfers, fees) can still
  inner-join cleanly to the dimension.
- `signed_amount` is positive for credits and negative for debits, computed
  at load time so analysts don't have to remember the convention.

---

## Sample queries

```sql
-- Monthly spend by category
SELECT * FROM analytics.monthly_spending_by_category
ORDER BY year_month DESC, total_spend DESC
LIMIT 20;

-- Top merchants by total debit volume
SELECT * FROM analytics.top_merchants;

-- Account-level cashflow trend
SELECT * FROM analytics.account_cashflow
WHERE account_id = 'A000001'
ORDER BY year_month;

-- Daily transaction volume — weekday vs weekend
SELECT day_name, ROUND(AVG(txn_count), 1) AS avg_daily_txns
FROM analytics.daily_transaction_volume
GROUP BY day_name, day_of_week
ORDER BY day_of_week;
```

---

## Data-quality checks

The pipeline runs a couple of dozen checks every load, grouped into five families:

| Family | What it catches |
|---|---|
| Row count | Empty tables (failed extract / DDL change). |
| Uniqueness | Duplicate natural or surrogate keys. |
| NULL constraint | Missing required columns on a dimension or fact row. |
| Referential integrity | Fact rows that point at non-existent dim keys. |
| Business rule | Negative or zero `amount` (magnitude must be positive). |

Failures of *required* checks raise `DataQualityError`, which marks the
Airflow task — and the DAG run — as failed.  Warning-only checks are logged
but do not break the run.

---

## Project layout

```
bank-transactions-etl/
├── dags/
│   └── bank_transactions_dag.py   # Airflow DAG (thin wrapper)
├── src/
│   ├── config.py                  # paths + constants
│   ├── generate_data.py           # synthetic CSV generator
│   ├── extract.py                 # CSV → DataFrame
│   ├── transform.py               # cleaning + surrogate keys
│   ├── load.py                    # idempotent DuckDB loads
│   ├── data_quality.py            # DQ check library + runner
│   └── pipeline.py                # plain-Python orchestrator
├── sql/
│   ├── ddl/                       # warehouse schemas + tables
│   │   ├── 00_schemas.sql
│   │   ├── 01_staging.sql
│   │   ├── 02_dim_customer.sql
│   │   ├── 03_dim_account.sql
│   │   ├── 04_dim_merchant.sql
│   │   ├── 05_dim_date.sql
│   │   └── 06_fact_transactions.sql
│   └── analytics/                 # presentation-layer views
│       ├── monthly_spending_by_category.sql
│       ├── top_merchants.sql
│       ├── account_cashflow.sql
│       └── daily_transaction_volume.sql
├── tests/
│   ├── conftest.py
│   ├── test_transform.py
│   ├── test_data_quality.py
│   └── test_load.py
├── data/                          # created at runtime; gitignored
│   ├── raw/                       # generated CSVs
│   └── warehouse/                 # DuckDB file
├── Makefile                       # `make pipeline`, `make test`, ...
├── requirements.txt               # core runtime
├── requirements-airflow.txt       # heavier extras for Airflow
├── pytest.ini
└── README.md
```

---

## Design decisions

| Decision | Why |
|---|---|
| **DuckDB** as the warehouse | One-file, ACID, real SQL. Ships in the repo; no server to run. |
| **Star schema** (Kimball) | The standard for analytics warehouses; quick to query, easy to extend. |
| **Hash-based surrogate keys** | Stable across runs → idempotent loads, deterministic tests. |
| **Three named schemas** (`staging`, `dwh`, `analytics`) | Self-documenting layout; lets each layer be rebuilt independently. |
| **Idempotent DELETE-then-INSERT loads** | Safe under Airflow retries; identical input → identical output. |
| **Logic in `src/`, thin DAG** | Lets unit tests run without Airflow; swapping orchestrators is one file. |
| **Synthetic data with deliberate mess** | Demonstrates that the transform layer actually does something (dedupe, normalise, etc.). |

---

## What I'd add next (not in scope here)

- **SCD Type 2** on `dim_customer` (track home-city changes over time).
- **Incremental partitioned loads** keyed on `dim_date` — only re-load the
  months that changed.
- **Great Expectations** as a drop-in replacement for `data_quality.py`, with
  the HTML data docs published as a GitHub Pages artifact.
- **dbt** for the SQL transformation layer, swapping the `_replace_table`
  helper for dbt models with their own tests.

---


