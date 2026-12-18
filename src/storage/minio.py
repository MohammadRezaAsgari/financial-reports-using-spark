"""MinIO/S3A storage helpers and streaming sinks."""

from __future__ import annotations

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from pyspark.sql import DataFrame, SparkSession

from src.aggregations.reports import min_max_from_15min_revenue
from src.config import Settings


def configure_s3a(spark: SparkSession, settings: Settings) -> None:
    """Point Spark's S3A filesystem at the MinIO service."""
    conf = {
        "spark.hadoop.fs.s3a.endpoint": settings.minio_endpoint,
        "spark.hadoop.fs.s3a.access.key": settings.minio_access_key,
        "spark.hadoop.fs.s3a.secret.key": settings.minio_secret_key,
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(settings.minio_use_ssl).lower(),
    }
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    for key, value in conf.items():
        spark.conf.set(key, value)
        # Runtime spark.conf changes are not always visible to executor tasks;
        # set the Hadoop keys directly so S3A sees them on every node.
        hadoop_conf.set(key.replace("spark.hadoop.", "", 1), value)


def ensure_bucket_exists(settings: Settings) -> None:
    """Create the report bucket if it does not exist yet."""
    client = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    try:
        client.head_bucket(Bucket=settings.minio_bucket)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        if code in {"404", "NoSuchBucket"}:
            client.create_bucket(Bucket=settings.minio_bucket)
        else:
            raise


def _write_csv(df: DataFrame, settings: Settings, report_name: str, batch_id: int) -> None:
    # Update mode can trigger a follow-up batch with no changed rows; skip it.
    if df.limit(1).count() == 0:
        return

    path = f"{settings.report_output_path(report_name)}/batch-{batch_id:010d}"
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(path)
    )


def write_report_batch(df: DataFrame, batch_id: int, settings: Settings, report_name: str) -> None:
    """Write a micro-batch as a unique CSV prefix in MinIO."""
    _write_csv(df, settings, report_name, batch_id)


def write_min_max_batch(df: DataFrame, batch_id: int, settings: Settings, report_name: str) -> None:
    """Derive the min/max report from a micro-batch of 15-minute revenues."""
    _write_csv(min_max_from_15min_revenue(df), settings, report_name, batch_id)
