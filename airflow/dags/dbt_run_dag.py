"""
dbt Model Runner DAG — triggers dbt transformations on Redshift
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "analytics-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

DBT_CMD = "cd /opt/dbt && dbt {command} --profiles-dir . --target prod {selector} --vars '{{run_date: {{{{ ds }}}}}}'"

with DAG(
    dag_id="dbt_daily_run",
    default_args=DEFAULT_ARGS,
    description="Daily dbt model runs on Redshift",
    schedule_interval="0 4 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["dbt", "analytics"],
) as dag:

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=DBT_CMD.format(command="deps", selector=""),
    )

    dbt_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=DBT_CMD.format(command="run", selector="--select staging"),
    )

    dbt_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=DBT_CMD.format(command="run", selector="--select marts"),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=DBT_CMD.format(command="test", selector=""),
    )

    dbt_docs = BashOperator(
        task_id="dbt_generate_docs",
        bash_command=DBT_CMD.format(command="docs generate", selector=""),
    )

    dbt_deps >> dbt_staging >> dbt_marts >> dbt_test >> dbt_docs
