# 🏗️ Data Lakehouse & ML Pipeline — Airflow · Kafka · Spark · dbt · Terraform

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)
![Apache Airflow](https://img.shields.io/badge/Airflow-2.8-017CEE?logo=apacheairflow)
![Apache Kafka](https://img.shields.io/badge/Kafka-3.6-231F20?logo=apachekafka)
![Apache Spark](https://img.shields.io/badge/Spark-3.5-E25A1C?logo=apachespark)
![dbt](https://img.shields.io/badge/dbt-1.7-FF694B?logo=dbt)
![Terraform](https://img.shields.io/badge/Terraform-1.6-7B42BC?logo=terraform)
![AWS](https://img.shields.io/badge/AWS-Deployed-FF9900?logo=amazonaws)

A production-grade **Data Lakehouse and ML Pipeline** built on AWS — real-time Kafka streaming ingestion, Apache Spark batch/streaming transforms, Apache Airflow orchestration, dbt data modelling, and full Terraform IaC for AWS EMR, MSK, Glue, S3, Redshift, and SageMaker.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Data Sources                              │
│  (Salesforce · CRM · APIs · Databases · Event Streams)      │
└──────────────┬──────────────────────────────────────────────┘
               │
┌──────────────▼──────────────────────────────────────────────┐
│           Apache Kafka (AWS MSK)                             │
│   Producers → Topics → Consumers → Schema Registry          │
└──────────────┬──────────────────────────────────────────────┘
               │
┌──────────────▼──────────────────────────────────────────────┐
│        AWS S3 Data Lakehouse                                 │
│   Bronze (Raw) → Silver (Cleansed) → Gold (Aggregated)      │
└──────────────┬──────────────────────────────────────────────┘
               │
┌──────────────▼──────────────────────────────────────────────┐
│     Apache Spark (AWS EMR)  +  dbt (Redshift)               │
│   Batch Jobs · Streaming · Data Models · Transformations     │
└──────────────┬──────────────────────────────────────────────┘
               │
┌──────────────▼──────────────────────────────────────────────┐
│    Apache Airflow (MWAA) — Orchestration                     │
│   DAGs · Sensors · Operators · SLA monitoring               │
└──────────────┬──────────────────────────────────────────────┘
               │
┌──────────────▼──────────────────────────────────────────────┐
│   AWS Redshift (DWH) + SageMaker (ML)                       │
│   BI Tools: Tableau · QuickSight · PowerBI                   │
└─────────────────────────────────────────────────────────────┘
```

---

## ✨ Features

- **Real-Time Streaming** — Kafka producers/consumers with schema validation and dead-letter queues
- **Multi-Layer Lakehouse** — Bronze/Silver/Gold S3 zones with Delta Lake / Iceberg table format
- **Spark Jobs** — Batch ETL and structured streaming with PySpark
- **dbt Models** — Staging → Marts transformation layer on Redshift
- **Airflow DAGs** — Orchestrated pipelines with sensors, retries, SLA alerting
- **ML Pipeline** — SageMaker training jobs, model registry, endpoint deployment
- **Full IaC** — Terraform modules for EMR, MSK (Kafka), S3, Redshift, MWAA, SageMaker
- **Data Quality** — Great Expectations checks integrated into DAG runs

---

## 🛠️ Tech Stack

| Layer | Technologies |
|-------|-------------|
| **Ingestion** | Apache Kafka (AWS MSK), AWS Kinesis, Python producers |
| **Storage** | AWS S3 (Data Lake), Apache Iceberg, Delta Lake |
| **Processing** | Apache Spark 3.5 (AWS EMR), PySpark |
| **Orchestration** | Apache Airflow 2.8 (AWS MWAA) |
| **Transform/Model** | dbt 1.7, Redshift SQL |
| **Warehouse** | AWS Redshift Serverless |
| **ML** | AWS SageMaker, scikit-learn, XGBoost |
| **IaC** | Terraform 1.6, AWS CDK |
| **Monitoring** | DataDog, CloudWatch, Airflow metrics |
| **CI/CD** | GitHub Actions, pre-commit hooks |

---

## 📁 Project Structure

```
data-lakehouse-ml-pipeline/
├── airflow/
│   ├── dags/                      # Airflow DAGs
│   │   ├── sales_pipeline_dag.py  # Main sales ETL pipeline
│   │   ├── ml_training_dag.py     # ML model training DAG
│   │   └── dbt_run_dag.py         # dbt model runner DAG
│   └── plugins/                   # Custom operators/sensors
├── kafka/
│   ├── producers/                 # Kafka message producers
│   └── consumers/                 # Kafka stream consumers
├── spark/
│   └── jobs/                      # PySpark ETL jobs
├── dbt/
│   ├── models/
│   │   ├── staging/               # Source → staged models
│   │   └── marts/                 # Business-ready marts
│   ├── macros/                    # Reusable macros
│   └── tests/                     # Data quality tests
├── terraform/
│   ├── modules/                   # Reusable Terraform modules
│   │   ├── vpc/
│   │   ├── emr/
│   │   ├── kafka/
│   │   └── s3/
│   └── environments/              # dev / prod
├── scripts/                       # Utility scripts
├── docker/                        # Local dev containers
├── docker-compose.yml
├── .env.example
└── README.md
```

---

## 🚀 Quick Start

### Prerequisites
- Python 3.11+, Docker & Docker Compose
- AWS CLI configured (`aws configure`)
- Terraform 1.6+

### 1. Local Development (Docker)
```bash
git clone https://github.com/sarveshpatil838/data-lakehouse-ml-pipeline.git
cd data-lakehouse-ml-pipeline
cp .env.example .env
docker-compose up --build
```

- **Airflow UI**: http://localhost:8080 (admin/admin)
- **Kafka UI**: http://localhost:9021
- **Spark UI**: http://localhost:4040

### 2. Deploy to AWS
```bash
cd terraform/environments/dev
terraform init
terraform plan
terraform apply
```

---

## 📄 License
MIT License
