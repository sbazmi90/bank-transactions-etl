"""Bank Transactions ETL package.

This package contains the core ETL logic for the bank-transactions data pipeline.
The modules are deliberately kept small and single-purpose so they can be unit
tested in isolation and orchestrated either by Airflow (see ``dags/``) or by the
plain-Python entrypoint (``src.pipeline``).
"""
