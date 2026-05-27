"""
PySpark Silver Layer Transformation
Cleanses and deduplicates Bronze data, applies schema enforcement, writes Iceberg Silver tables.
"""
import argparse
import logging
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, TimestampType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SALES_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("opportunity_id", StringType(), False),
    StructField("account_name", StringType(), True),
    StructField("deal_value", DoubleType(), True),
    StructField("stage", StringType(), True),
    StructField("owner_id", StringType(), True),
    StructField("region", StringType(), True),
    StructField("created_at", LongType(), True),
    StructField("_kafka_topic", StringType(), True),
    StructField("_ingested_at", StringType(), True),
])

VALID_STAGES = {"Prospecting", "Qualification", "Proposal", "Negotiation", "Closed Won", "Closed Lost"}
VALID_REGIONS = {"AMER", "EMEA", "APAC", "LATAM"}


def create_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue_catalog.warehouse", "s3://my-data-lake/iceberg/")
        .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def read_bronze(spark: SparkSession, source_path: str, date: str):
    logger.info(f"Reading bronze data from: {source_path}")
    df = spark.read.schema(SALES_SCHEMA).parquet(f"{source_path}/year=*/*/*/*.parquet")
    # Filter to today's partition
    return df.filter(F.col("_ingested_at").startswith(date))


def cleanse(df):
    logger.info("Applying data cleansing...")
    return (
        df
        # Drop nulls on required fields
        .dropna(subset=["event_id", "event_type", "opportunity_id"])
        # Validate enums
        .filter(F.col("stage").isin(VALID_STAGES))
        .filter(F.col("region").isin(VALID_REGIONS))
        # Clamp negative deal values
        .withColumn("deal_value", F.when(F.col("deal_value") < 0, 0.0).otherwise(F.col("deal_value")))
        # Trim strings
        .withColumn("account_name", F.trim(F.col("account_name")))
        .withColumn("owner_id", F.trim(F.col("owner_id")))
        # Parse timestamp
        .withColumn("event_ts", (F.col("created_at") / 1000).cast(TimestampType()))
        # Add partition columns
        .withColumn("year", F.year("event_ts"))
        .withColumn("month", F.month("event_ts"))
        .withColumn("day", F.dayofmonth("event_ts"))
        # Add processing metadata
        .withColumn("_processed_at", F.current_timestamp())
        .withColumn("_pipeline_version", F.lit("1.0.0"))
    )


def deduplicate(df):
    logger.info("Deduplicating on event_id...")
    from pyspark.sql.window import Window
    window = Window.partitionBy("event_id").orderBy(F.col("created_at").desc())
    return (
        df
        .withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def write_silver(df, dest_path: str):
    count = df.count()
    logger.info(f"Writing {count} records to silver layer: {dest_path}")
    (
        df.write
        .format("iceberg")
        .mode("append")
        .partitionBy("year", "month", "day")
        .save(dest_path)
    )
    logger.info("Silver write complete ✓")
    return count


def main():
    parser = argparse.ArgumentParser(description="Silver layer transformation")
    parser.add_argument("--date", required=True, help="Processing date YYYY-MM-DD")
    parser.add_argument("--source", required=True, help="S3 Bronze source path")
    parser.add_argument("--dest", required=True, help="S3 Silver destination path")
    args = parser.parse_args()

    logger.info(f"Starting silver transform for date: {args.date}")
    spark = create_spark_session("SilverTransform")
    try:
        bronze_df = read_bronze(spark, args.source, args.date)
        raw_count = bronze_df.count()
        logger.info(f"Bronze records loaded: {raw_count}")

        silver_df = cleanse(bronze_df)
        silver_df = deduplicate(silver_df)
        written = write_silver(silver_df, args.dest)
        logger.info(f"Silver transform complete: {raw_count} → {written} records")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
