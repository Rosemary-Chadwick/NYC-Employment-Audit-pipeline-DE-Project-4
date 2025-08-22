import os
import sys
from airflow.utils.dates import days_ago
from airflow.operators.python import PythonOperator
from airflow import DAG
from datetime import timedelta

current_path = os.path.dirname(os.path.abspath(__file__))
parent_path = os.path.abspath(os.path.join(current_path, "..", ".."))
sys.path.append(parent_path)
from src.logger import setup_logging
from src.ingestion.nyc_api_ingestion import main as nyc_apis_ingestion
from src.minio_to_snowflake import minio_raw_data_to_snowflake


def _run_nyc_apis_ingestion(**kwargs):
    ti = kwargs["ti"] #Airflow-integrated logging- metadata - and errors
    ti.log.info("Starting NYC APIs ingestion task")
    try:
        result = nyc_apis_ingestion()
        ti.log.info(f"NYC APIs ingestion completed: {result}")
        return result
    except Exception as e:
        ti.log.error(f"NYC APIs ingestion failed: {e}")
        raise


def _run_minio_to_snowflake(**kwargs):
    ti = kwargs["ti"]
    ti.log.info("Starting MinIO to Snowflake ingestion task")
    try:
        result = minio_raw_data_to_snowflake()
        ti.log.info(f"MinIO to Snowflake ingestion completed: {result}")
        return result
    except Exception as e:
        ti.log.error(f"MinIO to Snowflake ingestion failed: {e}")
        raise


with DAG(
    dag_id="nyc_apis_ingestion_dag",
    description="NYC APIs (Jobs & Payroll) ingestion pipeline - runs weekly",
    schedule_interval=timedelta(weeks=1),
    start_date=days_ago(1),
    catchup=False,
) as dag:

    nyc_apis_ingestion_task = PythonOperator(
        task_id="nyc_apis_ingestion",
        python_callable=_run_nyc_apis_ingestion,
        provide_context=True,
    )

    minio_to_snowflake_task = PythonOperator(
        task_id="minio_to_snowflake_ingestion",
        python_callable=_run_minio_to_snowflake,
        provide_context=True,
    )

    nyc_apis_ingestion_task >> minio_to_snowflake_task