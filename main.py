from __future__ import annotations

import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.exceptions import AirflowException
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, get_current_context, task

log = logging.getLogger(__name__)

# One absolute base path, mounted on every Airflow service (see docker-compose volumes).
DATA_DIR = Path(os.environ.get("GHO_DATA_DIR", "/opt/airflow/data"))
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"          # dim_countries/, dim_indicators/, gho_indicators/
FACTS_DIR = PROCESSED_DIR / "gho_indicators"    # facts only: this is what validate() reads
INDICATOR = "life expectancy"                   # keyword used to select indicators

# Default Args (task-level only; DAG-level settings go in DAG(...) below)
default_args = {
    "owner": "dataengineers",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

START_DATE = pendulum.datetime(2026, 11, 3, tz="America/Bogota")


# ----------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------
def _run_date(context):
    """Date of this run. Manual runs in Airflow 3 may have no logical_date."""
    ts = context.get("logical_date") or context["dag_run"].run_after
    return ts.date()


def _resolve_run_dir() -> Path:
    """Run folder sent by DAG 1 through conf; for manual runs, use the latest snapshot.
    
    MUST only be called from within a task (which has context).
    """
    conf = get_current_context()["dag_run"].conf or {}
    if conf.get("run_dir"):
        return Path(conf["run_dir"])
    runs = sorted(p for p in RAW_DIR.glob("gho_*") if p.is_dir())
    if not runs:
        raise AirflowException(f"No run_dir in conf and no gho_* folder in {RAW_DIR}")
    log.warning("No run_dir in conf; using the latest snapshot: %s", runs[-1])
    return runs[-1]


# DAG 1 task
@task
def download_and_save() -> str:
    """WHO API -> raw JSON files + manifest + _catalog.json + _countries.json.

    Returns the run folder as a string (small value for XCom; the data stays on disk).
    """
    from api.gho_client import (
        build_session,
        download_indicators,
        get_countries,
        get_indicator_catalog,
        save_raw_data,
        save_reference_data,
    )

    run_date = _run_date(get_current_context())
    session = build_session()

    # FULL catalog is the indicator dimension; only the selected codes are downloaded.
    full_catalog = get_indicator_catalog(session)
    keyword = INDICATOR.lower()
    selected = [c for c in full_catalog if keyword in c["IndicatorName"].lower()]
    if not selected:
        raise AirflowException(f"No indicators match {INDICATOR!r}")
    log.info("Downloading %s indicators matching %r", len(selected), INDICATOR)

    results, failures = download_indicators(session, [c["IndicatorCode"] for c in selected])

    # Save what we got, even if some failed, then decide.
    run_dir = save_raw_data(results, RAW_DIR, failures, run_date)
    save_reference_data(run_dir, full_catalog, get_countries(session))

    if failures:
        # Files are saved; a retry rewrites the same dated files (idempotent).
        raise AirflowException(f"{len(failures)} indicators failed: {failures}")
    return str(run_dir)


# Plain business logic functions (no @task)
def _transform_impl() -> None:
    """Transform business logic."""
    from datatransformation.gho_transform import (
        build_spark,
        clean,
        read_countries,
        read_raw,
        write_parquet,
    )
    from db.load import read_catalog, write_dimensions
    
    run_dir = _resolve_run_dir()
    spark = build_spark()
    try:
        countries = read_countries(spark, run_dir)
        catalog = read_catalog(spark, run_dir)
        write_dimensions(countries, catalog, PROCESSED_DIR)
        cleaned = clean(read_raw(spark, run_dir), countries)
        write_parquet(cleaned, FACTS_DIR)
    finally:
        spark.stop()


def _validate_impl() -> None:
    """Validate business logic."""
    from validate.validate import validate
    validate(str(FACTS_DIR))


def _staging_impl() -> int:
    """Staging business logic."""
    from db.load import (
        close_conn_cursor,
        copy_dimensions,
        copy_facts,
        create_schema_and_tables,
        get_conn_cursor,
        load_data,
        truncate_staging,
    )
    
    run_dir = _resolve_run_dir()
    conn, cur = None, None
    try:
        conn, cur = get_conn_cursor()
        countries, catalog = load_data(run_dir)
        create_schema_and_tables(cur)
        truncate_staging(cur)
        copy_dimensions(cur, countries, catalog)
        n = copy_facts(cur, str(FACTS_DIR))
        conn.commit()
        log.info("staging table update completed: %s fact rows", n)
        return n
    except Exception as e:
        if conn:
            conn.rollback()
        log.error("An error occurred during the update of staging: %s", e)
        raise
    finally:
        if conn and cur:
            close_conn_cursor(conn, cur)


def _core_impl() -> dict[str, int]:
    """Core business logic."""
    from db.load import (
        build_core,
        close_conn_cursor,
        create_schema_and_tables,
        get_conn_cursor,
    )
    
    conn, cur = None, None
    try:
        conn, cur = get_conn_cursor()
        create_schema_and_tables(cur)
        counts = build_core(cur)
        conn.commit()
        log.info("core table update completed: %s", counts)
        return counts
    except Exception as e:
        if conn:
            conn.rollback()
        log.error("An error occurred during the update of core: %s", e)
        raise
    finally:
        if conn and cur:
            close_conn_cursor(conn, cur)


# ----------------------------------------------------------------------
# DAG 1: gho_extract
# ----------------------------------------------------------------------
with DAG(
    dag_id="gho_extract",
    default_args=default_args,
    description="DAG to download GHO indicators and save the raw JSON snapshot",
    schedule="0 10 * * 1",          # Mondays 10:00 Bogota; WHO data changes slowly
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    tags=["gho", "extract"],
) as dag_extract:
    download_and_save() >> TriggerDagRunOperator(
        task_id="trigger_update_db",
        trigger_dag_id="gho_update_db",
        # DAGs do not share XCom, so the run folder travels in conf
        conf={"run_dir": "{{ ti.xcom_pull(task_ids='download_and_save') }}"},
    )


# ----------------------------------------------------------------------
# DAG 2: gho_update_db
# ----------------------------------------------------------------------
with DAG(
    dag_id="gho_update_db",
    default_args=default_args,
    description="DAG to clean the raw snapshot with Spark, validate it and load staging and core",
    schedule=None,                  # triggered by gho_extract (or manually)
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    tags=["gho", "transform", "load"],
) as dag_update:
    @task
    def transform():
        return _transform_impl()
    
    @task
    def validate_task():
        return _validate_impl()
    
    @task
    def staging():
        return _staging_impl()
    
    @task
    def core():
        return _core_impl()
    
    transform() >> validate_task() >> staging() >> core()
