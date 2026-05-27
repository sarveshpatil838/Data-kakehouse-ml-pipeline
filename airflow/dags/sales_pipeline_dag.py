"""
Sales Data Pipeline DAG
Orchestrates: Kafka ingestion → Spark ETL → dbt models → Data quality checks
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.emr import (
    EmrCreateJobFlowOperator,
    EmrAddStepsOperator,
    EmrTerminateJobFlowOperator,
)
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from airflow.providers.amazon.aws.operators.s3 import S3CopyObjectOperator
from airflow.utils.task_group import TaskGroup
import boto3
import logging

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": ["sarvesh8388@gmail.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "sla": timedelta(hours=2),
}

EMR_CLUSTER_CONFIG = {
    "Name": "sales-pipeline-cluster",
    "ReleaseLabel": "emr-6.15.0",
    "Applications": [{"Name": "Spark"}, {"Name": "Hadoop"}],
    "Instances": {
        "InstanceGroups": [
            {"Name": "Master", "Market": "ON_DEMAND", "InstanceRole": "MASTER",
             "InstanceType": "m5.xlarge", "InstanceCount": 1},
            {"Name": "Worker", "Market": "SPOT", "InstanceRole": "CORE",
             "InstanceType": "m5.2xlarge", "InstanceCount": 2},
        ],
        "KeepJobFlowAliveWhenNoSteps": False,
        "TerminationProtected": False,
    },
    "JobFlowRole": "EMR_EC2_DefaultRole",
    "ServiceRole": "EMR_DefaultRole",
    "LogUri": "s3://{{ var.value.s3_bucket }}/emr-logs/",
    "Tags": [{"Key": "Project", "Value": "data-lakehouse"}],
}

SPARK_STEPS = [
    {
        "Name": "Bronze: Ingest raw data from S3",
        "ActionOnFailure": "TERMINATE_CLUSTER",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit", "--deploy-mode", "cluster",
                "s3://{{ var.value.s3_bucket }}/spark-jobs/bronze_ingestion.py",
                "--date", "{{ ds }}",
                "--source", "s3://{{ var.value.s3_bucket }}/raw/",
                "--dest", "s3://{{ var.value.s3_bucket }}/bronze/",
            ],
        },
    },
    {
        "Name": "Silver: Cleanse and deduplicate",
        "ActionOnFailure": "TERMINATE_CLUSTER",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit", "--deploy-mode", "cluster",
                "s3://{{ var.value.s3_bucket }}/spark-jobs/silver_transform.py",
                "--date", "{{ ds }}",
                "--source", "s3://{{ var.value.s3_bucket }}/bronze/",
                "--dest", "s3://{{ var.value.s3_bucket }}/silver/",
            ],
        },
    },
    {
        "Name": "Gold: Aggregate business metrics",
        "ActionOnFailure": "TERMINATE_CLUSTER",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit", "--deploy-mode", "cluster",
                "s3://{{ var.value.s3_bucket }}/spark-jobs/gold_aggregation.py",
                "--date", "{{ ds }}",
                "--source", "s3://{{ var.value.s3_bucket }}/silver/",
                "--dest", "s3://{{ var.value.s3_bucket }}/gold/",
            ],
        },
    },
]


def validate_source_data(**context):
    """Validate that source data exists in S3 before processing."""
    s3 = boto3.client("s3")
    bucket = context["var"]["value"].get("s3_bucket", "my-data-lake")
    prefix = f"raw/sales/{context['ds']}/"
    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    count = response.get("KeyCount", 0)
    if count == 0:
        raise ValueError(f"No source data found at s3://{bucket}/{prefix}")
    logger.info(f"Found {count} source files at s3://{bucket}/{prefix}")
    return count


def run_data_quality_checks(**context):
    """Run Great Expectations data quality suite."""
    import subprocess
    result = subprocess.run(
        ["great_expectations", "checkpoint", "run", "sales_silver_checkpoint"],
        capture_output=True, text=True
    )
    if result.returncode != 0:
        raise RuntimeError(f"Data quality checks failed:\n{result.stderr}")
    logger.info("Data quality checks passed ✓")


with DAG(
    dag_id="sales_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end sales data pipeline: Kafka → S3 → Spark → dbt → Redshift",
    schedule_interval="0 2 * * *",  # Daily at 2am UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["sales", "etl", "lakehouse"],
    max_active_runs=1,
) as dag:

    validate_source = PythonOperator(
        task_id="validate_source_data",
        python_callable=validate_source_data,
    )

    with TaskGroup("emr_spark_jobs") as emr_group:
        create_cluster = EmrCreateJobFlowOperator(
            task_id="create_emr_cluster",
            job_flow_overrides=EMR_CLUSTER_CONFIG,
            aws_conn_id="aws_default",
        )

        add_steps = EmrAddStepsOperator(
            task_id="submit_spark_steps",
            job_flow_id="{{ task_instance.xcom_pull('emr_spark_jobs.create_emr_cluster', key='return_value') }}",
            steps=SPARK_STEPS,
            aws_conn_id="aws_default",
        )

        wait_for_steps = EmrStepSensor(
            task_id="wait_for_spark_completion",
            job_flow_id="{{ task_instance.xcom_pull('emr_spark_jobs.create_emr_cluster', key='return_value') }}",
            step_id="{{ task_instance.xcom_pull('emr_spark_jobs.submit_spark_steps', key='return_value')[0] }}",
            aws_conn_id="aws_default",
        )

        terminate_cluster = EmrTerminateJobFlowOperator(
            task_id="terminate_emr_cluster",
            job_flow_id="{{ task_instance.xcom_pull('emr_spark_jobs.create_emr_cluster', key='return_value') }}",
            aws_conn_id="aws_default",
            trigger_rule="all_done",
        )

        create_cluster >> add_steps >> wait_for_steps >> terminate_cluster

    quality_checks = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    run_dbt = BashOperator(
        task_id="run_dbt_models",
        bash_command=(
            "cd /opt/dbt && "
            "dbt run --profiles-dir . --target prod --select marts.sales+ "
            "--vars '{run_date: {{ ds }}}'"
        ),
    )

    dbt_test = BashOperator(
        task_id="run_dbt_tests",
        bash_command="cd /opt/dbt && dbt test --profiles-dir . --target prod --select marts.sales+",
    )

    validate_source >> emr_group >> quality_checks >> run_dbt >> dbt_test
