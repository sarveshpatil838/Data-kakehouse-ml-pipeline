"""
ML Model Training DAG
Orchestrates: Feature extraction → SageMaker training → Model evaluation → Registry
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.sagemaker import (
    SageMakerTrainingOperator,
    SageMakerModelOperator,
    SageMakerEndpointOperator,
)
import boto3
import json
import logging

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "ml-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}

TRAINING_JOB_CONFIG = {
    "TrainingJobName": "sales-forecast-{{ ds_nodash }}",
    "AlgorithmSpecification": {
        "TrainingImage": "683313688378.dkr.ecr.us-east-1.amazonaws.com/sagemaker-xgboost:1.7-1",
        "TrainingInputMode": "File",
    },
    "RoleArn": "{{ var.value.sagemaker_role_arn }}",
    "InputDataConfig": [
        {
            "ChannelName": "train",
            "DataSource": {
                "S3DataSource": {
                    "S3DataType": "S3Prefix",
                    "S3Uri": "s3://{{ var.value.s3_bucket }}/ml/features/train/{{ ds }}/",
                    "S3DataDistributionType": "FullyReplicated",
                }
            },
            "ContentType": "text/csv",
        }
    ],
    "OutputDataConfig": {
        "S3OutputPath": "s3://{{ var.value.s3_bucket }}/ml/models/sales-forecast/"
    },
    "ResourceConfig": {
        "InstanceType": "ml.m5.xlarge",
        "InstanceCount": 1,
        "VolumeSizeInGB": 20,
    },
    "StoppingCondition": {"MaxRuntimeInSeconds": 3600},
    "HyperParameters": {
        "max_depth": "6",
        "eta": "0.3",
        "num_round": "100",
        "objective": "reg:squarederror",
        "eval_metric": "rmse",
    },
}


def extract_features(**context):
    """Extract and engineer features from Gold layer for ML training."""
    import pandas as pd
    import boto3

    s3 = boto3.client("s3")
    bucket = context["var"]["value"].get("s3_bucket", "my-data-lake")

    # Read gold layer data (simplified example)
    logger.info(f"Extracting features for training date: {context['ds']}")
    # In production: read Parquet from S3 gold layer, engineer features
    features = {
        "feature_count": 1000,
        "train_path": f"s3://{bucket}/ml/features/train/{context['ds']}/",
    }
    context["task_instance"].xcom_push(key="features", value=features)
    logger.info(f"Feature extraction complete: {features['feature_count']} samples")


def evaluate_model(**context):
    """Evaluate trained model and decide whether to promote to production."""
    sm = boto3.client("sagemaker")
    training_job_name = f"sales-forecast-{context['ds_nodash']}"

    response = sm.describe_training_job(TrainingJobName=training_job_name)
    metrics = response.get("FinalMetricDataList", [])
    rmse = next((m["Value"] for m in metrics if m["MetricName"] == "validation:rmse"), None)

    logger.info(f"Model RMSE: {rmse}")
    threshold = float(context["var"]["value"].get("rmse_threshold", "0.15"))

    if rmse and rmse < threshold:
        logger.info(f"Model meets quality threshold ({rmse} < {threshold}). Promoting.")
        return "register_model"
    else:
        logger.warning(f"Model below quality threshold ({rmse} >= {threshold}). Skipping.")
        return "skip_deployment"


with DAG(
    dag_id="ml_model_training",
    default_args=DEFAULT_ARGS,
    description="SageMaker ML training pipeline for sales forecasting",
    schedule_interval="0 6 * * 1",  # Weekly on Mondays
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["ml", "sagemaker", "forecasting"],
) as dag:

    extract = PythonOperator(
        task_id="extract_features",
        python_callable=extract_features,
    )

    train = SageMakerTrainingOperator(
        task_id="train_model",
        config=TRAINING_JOB_CONFIG,
        aws_conn_id="aws_default",
        wait_for_completion=True,
    )

    evaluate = BranchPythonOperator(
        task_id="evaluate_model",
        python_callable=evaluate_model,
    )

    register = SageMakerModelOperator(
        task_id="register_model",
        config={
            "ModelName": "sales-forecast-{{ ds_nodash }}",
            "PrimaryContainer": {
                "Image": "683313688378.dkr.ecr.us-east-1.amazonaws.com/sagemaker-xgboost:1.7-1",
                "ModelDataUrl": "s3://{{ var.value.s3_bucket }}/ml/models/sales-forecast/sales-forecast-{{ ds_nodash }}/output/model.tar.gz",
            },
            "ExecutionRoleArn": "{{ var.value.sagemaker_role_arn }}",
        },
        aws_conn_id="aws_default",
    )

    skip = EmptyOperator(task_id="skip_deployment")

    extract >> train >> evaluate >> [register, skip]
