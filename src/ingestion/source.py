"""Streaming source and static reference ingestion."""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType

from src.config import Settings

LOGGER = logging.getLogger(__name__)

# Explicit schema for the streaming CSV source. We only declare fields needed by
# the reports plus CDR_ID_1 for debugging/data-quality checks.
TRANSACTION_SCHEMA = StructType(
    [
        StructField("RECORD_DATE", StringType(), True),
        StructField("PAYTYPE_515", StringType(), True),
        StructField("DEBIT_AMOUNT_42", DecimalType(18, 6), True),
        StructField("CDR_ID_1", StringType(), True),
    ]
)


def build_spark(settings: Settings) -> SparkSession:
    """Create a SparkSession for the application."""
    spark = (
        SparkSession.builder.master(settings.spark_master)
        .appName(settings.spark_app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    LOGGER.info("Spark session created (master=%s, app=%s)", settings.spark_master, settings.spark_app_name)
    return spark


def read_transactions_stream(spark: SparkSession, settings: Settings) -> DataFrame:
    """Read transaction CSV files as a Structured Streaming file source."""
    LOGGER.info("Starting file stream from %s", settings.input_dir)
    return (
        spark.readStream.schema(TRANSACTION_SCHEMA)
        .option("header", True)
        .option("maxFilesPerTrigger", settings.max_files_per_trigger)
        .csv(settings.input_path)
    )


def load_reference_paytypes(spark: SparkSession, settings: Settings) -> DataFrame:
    """Load the static paytype mapping from Ref.xlsx and return a Spark DataFrame."""
    ref_path = Path(settings.reference_path)
    if not ref_path.exists():
        raise FileNotFoundError(f"Reference file not found: {settings.reference_path}")

    LOGGER.info("Loading reference mapping from %s", ref_path)
    pdf = _read_reference_excel(ref_path)

    required = {"PayType", "value"}
    missing = required - set(pdf.columns)
    if missing:
        raise ValueError(f"Reference file missing required columns: {sorted(missing)}")

    pdf = pdf[["PayType", "value"]].copy()
    pdf["PayType"] = pdf["PayType"].astype(str).str.strip()
    pdf["value"] = pdf["value"].astype(str).str.strip()

    ref_df = spark.createDataFrame(pdf.to_dict(orient="records"))
    return ref_df.select(
        F.col("PayType").cast(StringType()).alias("PayType"),
        F.col("value").cast(StringType()).alias("PayType_Label"),
    ).dropDuplicates(["PayType"])


def _read_reference_excel(path: Path):
    import pandas as pd

    return pd.read_excel(path, dtype={"PayType": str, "value": str})
