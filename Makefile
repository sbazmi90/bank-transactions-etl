# -------------------------------------------------------------------------
# Convenience targets for local development.
#
# Most users only need:
#     make install   – install Python dependencies
#     make pipeline  – run the full ETL end-to-end (no Airflow needed)
#     make test      – run the pytest suite
# -------------------------------------------------------------------------

PYTHON ?= python3

.PHONY: help install pipeline generate test clean airflow-init airflow-run

help:        ## Show this help.
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

install:     ## Install core runtime + test dependencies.
	$(PYTHON) -m pip install -r requirements.txt

generate:    ## Generate the synthetic CSVs only.
	$(PYTHON) -m src.generate_data

pipeline:    ## Run the full ETL pipeline end-to-end.
	$(PYTHON) -m src.pipeline

test:        ## Run the pytest suite.
	$(PYTHON) -m pytest -v

clean:       ## Delete generated CSVs and warehouse files.
	rm -rf data/raw/*.csv data/warehouse/*.duckdb data/warehouse/*.duckdb.wal

airflow-init:  ## Bootstrap a local Airflow standalone environment.
	AIRFLOW_HOME=$$PWD/airflow_home AIRFLOW__CORE__DAGS_FOLDER=$$PWD/dags \
		airflow db migrate

airflow-run:   ## Start Airflow standalone (UI at http://localhost:8080).
	AIRFLOW_HOME=$$PWD/airflow_home AIRFLOW__CORE__DAGS_FOLDER=$$PWD/dags \
		AIRFLOW__CORE__LOAD_EXAMPLES=False airflow standalone
