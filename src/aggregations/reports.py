"""Report aggregation definitions for Structured Streaming."""

from __future__ import annotations

from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config import Settings


def _to_toman(amount, settings: Settings):
    """Convert the summed millirial amount to Toman with exact decimal math."""
    factor = F.lit(Decimal(settings.revenue_conversion_factor)).cast(T.DecimalType(18, 6))
    return (amount / factor).cast("decimal(18, 2)")


def _windowed_revenue(df: DataFrame, settings: Settings, *, with_label: bool = False) -> DataFrame:
    """Common 15-minute window revenue aggregation by paytype."""
    windowed = df.withWatermark("RECORD_DATE", settings.watermark_duration)

    group_cols = [F.window(F.col("RECORD_DATE"), "15 minutes"), F.col("PAYTYPE_515")]
    if with_label:
        group_cols.append(F.col("PayType_Label"))

    aggregated = windowed.groupBy(*group_cols).agg(
        F.sum("DEBIT_AMOUNT_42").alias("revenue_millirials")
    )

    select_cols = [
        F.col("window.start").alias("RECORD_DATE"),
        F.col("PAYTYPE_515").alias("PayType"),
    ]
    if with_label:
        select_cols.append(F.col("PayType_Label").alias("PayType_Label"))
    select_cols.append(_to_toman(F.col("revenue_millirials"), settings).alias("revenue"))

    return aggregated.select(*select_cols)


def daily_revenue(df: DataFrame, settings: Settings) -> DataFrame:
    """Report 1: total revenue per UTC calendar day.

    A one-day event-time window is used instead of `to_date` because Spark only
    recognizes a window on the watermark column as a valid append-mode
    aggregation. Windows are aligned to midnight UTC.
    """
    return (
        df.withWatermark("RECORD_DATE", settings.watermark_duration)
        .groupBy(F.window(F.col("RECORD_DATE"), "1 day").alias("day_window"))
        .agg(F.sum("DEBIT_AMOUNT_42").alias("revenue_millirials"))
        .select(
            F.col("day_window.start").alias("date"),
            _to_toman(F.col("revenue_millirials"), settings).alias("revenue"),
        )
    )


def revenue_per_paytype_15min(df: DataFrame, settings: Settings) -> DataFrame:
    """Report 2: revenue per 15-minute window and numeric paytype."""
    return _windowed_revenue(df, settings, with_label=False)


def min_max_from_15min_revenue(window_revenue: DataFrame) -> DataFrame:
    """Build report 3 from a finite micro-batch of 15-minute revenues.

    This is intentionally a batch transformation applied inside `foreachBatch`:
    a second stateful streaming aggregation over streaming aggregates triggers
    Spark's global-watermark correctness check. Computing it per micro-batch is
    simpler and keeps the report streaming end-to-end.
    """
    maximum = (
        window_revenue.groupBy("PayType")
        .agg(F.max("revenue").alias("revenue"), F.max_by("RECORD_DATE", "revenue").alias("RECORD_DATE"))
        .select(
            F.col("PayType").cast("string"),
            F.lit("maximum").alias("metric"),
            "RECORD_DATE",
            "revenue",
        )
    )

    minimum = (
        window_revenue.groupBy("PayType")
        .agg(F.min("revenue").alias("revenue"), F.min_by("RECORD_DATE", "revenue").alias("RECORD_DATE"))
        .select(
            F.col("PayType").cast("string"),
            F.lit("minimum").alias("metric"),
            "RECORD_DATE",
            "revenue",
        )
    )

    return maximum.unionByName(minimum)


def revenue_and_count_per_paytype_15min(df: DataFrame, settings: Settings) -> DataFrame:
    """Report 4: revenue and record count per 15-minute window and paytype label."""
    return (
        df.withWatermark("RECORD_DATE", settings.watermark_duration)
        .groupBy(F.window(F.col("RECORD_DATE"), "15 minutes"), F.col("PayType_Label"))
        .agg(
            F.sum("DEBIT_AMOUNT_42").alias("revenue_millirials"),
            F.count(F.lit(1)).alias("Record_Count"),
        )
        .select(
            F.col("window.start").alias("RECORD_DATE"),
            F.col("PayType_Label").alias("PayType"),
            F.col("Record_Count").cast("long"),
            _to_toman(F.col("revenue_millirials"), settings).alias("revenue"),
        )
    )
