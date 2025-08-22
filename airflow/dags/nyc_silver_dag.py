from src.logger import setup_logging
import os
import sys
from airflow.utils.dates import days_ago
from airflow.operators.bash import BashOperator
from airflow import DAG
from datetime import timedelta

current_path = os.path.dirname(os.path.abspath(__file__))
parent_path = os.path.abspath(os.path.join(current_path, "..", ".."))
sys.path.append(parent_path)


with DAG(
    dag_id="nyc_silver_dag",
    description="dbt silver layer pipeline for NYC data",
    schedule_interval=timedelta(weeks=1),
    start_date=days_ago(1),
    catchup=False,
) as dag:

    dbt_debug_task = BashOperator(
        task_id="dbt_debug",
        bash_command="cd /workspaces/project-4/dbt/nyc_jobs_analytics && dbt debug",
    )

    dbt_run_silver_task = BashOperator(
        task_id="dbt_run_silver",
        bash_command="cd /workspaces/project-4/dbt/nyc_jobs_analytics && dbt run --select silver",
    )

    dbt_test_silver_task = BashOperator(
        task_id="dbt_test_silver",
        bash_command="cd /workspaces/project-4/dbt/nyc_jobs_analytics && dbt test --select silver",
    )

    dbt_debug_task >> dbt_run_silver_task >> dbt_test_silver_task
