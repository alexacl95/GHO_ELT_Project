from __future__ import annotations

import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG
from api.gho_client import download_indicators_api, save_snapshot
from datatransformation.gho_transform import transform_data
from db.load import core_table, staging_table
from validate.validate import validate

log = logging.getLogger(__name__)

# One absolute base path, mounted on every Airflow service (see docker-compose volumes).
DATA_DIR = Path(os.environ.get("GHO_DATA_DIR", "/opt/airflow/data"))
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"          # dim_countries/, dim_indicators/, gho_indicators/
FACTS_DIR = PROCESSED_DIR / "gho_indicators"    # facts only: this is what validate() reads
INDICATOR = "life expectancy"                   # keyword used to select indicators
START_DATE = pendulum.datetime(2026, 11, 3, tz="America/Bogota")


# Default Args (task-level only; DAG-level settings go in DAG(...) below)
default_args = {
    "owner": "dataengineers",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "max_active_runs": 1,
    "dagrun_timeout": timedelta(hours=1),
    "start_date": START_DATE,
}

# ----------------------------------------------------------------------
# DAG 1: gho_extract
# ----------------------------------------------------------------------
with DAG(
    dag_id="gho_extract",
    default_args=default_args,
    description="DAG to download GHO indicators and save the raw JSON snapshot",
    schedule="0 10 * * *",          # Mondays 10:00 Bogota; WHO data changes slowly
    catchup=False,
    tags=["gho", "extract"],
) as dag_extract:

    # Define tasks
    results = download_indicators_api(INDICATOR)
    run_dir = save_snapshot(results)

    trigger_update_db = TriggerDagRunOperator(
        task_id="trigger_update_db",
        trigger_dag_id="gho_update_db",
        # DAGs do not share XCom, so the run folder travels in conf
        conf={"run_dir": "{{ ti.xcom_pull(task_ids='save_snapshot') }}"},
    )

    # Define dependencies
    results >> run_dir >> trigger_update_db

# ----------------------------------------------------------------------
# DAG 2: gho_update_db
# ----------------------------------------------------------------------
with DAG(
    dag_id="gho_update_db",
    default_args=default_args,
    description="DAG to clean the raw snapshot with Spark, validate it and load staging and core",
    schedule=None,                  # triggered by gho_extract (or manually)
    catchup=False,
    tags=["gho", "transform", "load"],
) as dag_update:

    # Define tasks
    # run_dir is read from dag_run.conf inside transform_data (set by gho_extract)
    transform = transform_data(FACTS_DIR)
    validate_task = validate()  # uses default path: data/processed/gho_indicators
    staging = staging_table()
    core = core_table()

    # Define dependencies
    transform >> validate_task >> staging >> core