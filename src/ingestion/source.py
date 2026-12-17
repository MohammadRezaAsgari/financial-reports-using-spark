"""Streaming source and static reference ingestion."""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType

from src.config import Settings

LOGGER = logging.getLogger(__name__)

# Explicit schema for the streaming CSV source. All source columns are declared
# in their original order so Spark maps fields by position; only the fields used
# by the reports are cast/parsed downstream.
TRANSACTION_SCHEMA = StructType(
    [
        StructField("ROAMSTATE_519", StringType(), True),
        StructField("CUST_LOCAL_START_DATE_15", StringType(), True),
        StructField("CDR_ID_1", StringType(), True),
        StructField("CDR_SUB_ID_2", StringType(), True),
        StructField("CDR_TYPE_3", StringType(), True),
        StructField("SPLIT_CDR_REASON_4", StringType(), True),
        StructField("RECORD_DATE", StringType(), True),
        StructField("PAYTYPE_515", StringType(), True),
        StructField("DEBIT_AMOUNT_42", DecimalType(18, 6), True),
        StructField("SERVICEFLOW_498", StringType(), True),
        StructField("EVENTSOURCE_CATE_17", StringType(), True),
        StructField("USAGE_SERVICE_TYPE_19", StringType(), True),
        StructField("SPECIALNUMBERINDICATOR_534", StringType(), True),
        StructField("BE_ID_30", StringType(), True),
        StructField("CALLEDPARTYIMSI_495", StringType(), True),
        StructField("CALLINGPARTYIMSI_494", StringType(), True),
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
    rows = _read_reference_excel(ref_path)

    required = {"PayType", "value"}
    missing = required - set(rows[0].keys()) if rows else required
    if missing:
        raise ValueError(f"Reference file missing required columns: {sorted(missing)}")

    ref_df = spark.createDataFrame(rows)
    return ref_df.select(
        F.trim(F.col("PayType").cast(StringType())).alias("PayType"),
        F.trim(F.col("value").cast(StringType())).alias("PayType_Label"),
    ).dropDuplicates(["PayType"])


def _read_reference_excel(path: Path) -> list[dict]:
    from openpyxl import load_workbook

    workbook = load_workbook(path, read_only=True, data_only=True)
    sheet = workbook.active
    values = list(sheet.iter_rows(values_only=True))
    workbook.close()
    if not values:
        return []

    headers = [str(h).strip() if h is not None else "" for h in values[0]]
    rows = []
    for row in values[1:]:
        record = {headers[i]: row[i] for i in range(min(len(headers), len(row)))}
        if all(v is None or str(v).strip() == "" for v in record.values()):
            continue
        rows.append(record)
    return rows
