"""
### Olist Analytics Pipeline DAG

This DAG orchestrates the end-to-end data processing workflow for the Brazilian E-Commerce dataset by Olist:
1. **run_ingestion**: Runs `load_raw.py` to truncate and reload CSV data into the `olist_raw` MySQL database schema.
2. **run_dbt_run**: Executes `dbt run` to materialize staging views, star-schema mart tables, and aggregated analytics tables.
3. **run_dbt_test**: Executes `dbt test` to enforce schema validation rules, uniqueness, non-nullability, and foreign key relationships.
4. **notify_success**: Executes a Python summary notification once all data loading and validation tests pass successfully.
"""

import os
import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Default paths - can be overridden via environment variables
PIPELINE_ROOT = os.getenv("PIPELINE_ROOT", "/opt/airflow/dags/olist-analytics-pipeline")
INGESTION_SCRIPT = os.path.join(PIPELINE_ROOT, "ingestion", "load_raw.py")
DBT_PROJECT_DIR = os.path.join(PIPELINE_ROOT, "dbt_project")

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def print_success_notification(**context):
    """Print execution summary notification upon successful DAG run."""
    logical_date = context.get("logical_date") or context.get("execution_date")
    completion_time = datetime.now().isoformat()
    
    summary = f"""
    ================================================================
    OLIST ANALYTICS PIPELINE COMPLETED SUCCESSFULLY!
    ----------------------------------------------------------------
    DAG ID          : {context.get('dag').dag_id}
    Run ID          : {context.get('run_id')}
    Logical Date    : {logical_date}
    Completed At    : {completion_time}
    Status          : SUCCESS - Raw Ingested, dbt Transformed & Validated
    ================================================================
    """
    print(summary)
    return summary


with DAG(
    dag_id="olist_analytics_pipeline",
    default_args=default_args,
    description="End-to-end Olist Brazilian E-Commerce ETL & Analytics Pipeline",
    schedule_interval="@daily",
    catchup=False,
    doc_md=__doc__,
) as dag:

    # Task 1: Ingest raw CSV files into olist_raw MySQL schema
    run_ingestion = BashOperator(
        task_id="run_ingestion",
        bash_command=f"python {INGESTION_SCRIPT}",
    )

    # Task 2: Run dbt models (staging views, mart tables, analytics tables)
    run_dbt_run = BashOperator(
        task_id="run_dbt_run",
        bash_command=f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}",
    )

    # Task 3: Run dbt tests (schema validation and data quality assertions)
    run_dbt_test = BashOperator(
        task_id="run_dbt_test",
        bash_command=f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}",
    )

    # Task 4: Final notification task (runs only if dbt test succeeds)
    notify_success = PythonOperator(
        task_id="notify_success",
        python_callable=print_success_notification,
    )

    # Enforce strict sequential workflow
    run_ingestion >> run_dbt_run >> run_dbt_test >> notify_success
