"""Entry point for the financial reports streaming pipeline."""

from __future__ import annotations

import logging
import sys

from pyspark.sql import DataFrame

from src.aggregations.reports import (
    daily_revenue,
    revenue_and_count_per_paytype_15min,
    revenue_per_paytype_15min,
)
from src.config import Settings, load_settings
from src.ingestion.source import build_spark, load_reference_paytypes, read_transactions_stream
from src.storage.minio import (
    configure_s3a,
    ensure_bucket_exists,
    write_min_max_batch,
    write_report_batch,
)
from src.transformations.cleaning import parse_and_clean_transactions
from src.transformations.enrichment import enrich_with_paytype

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    stream=sys.stdout,
)
LOGGER = logging.getLogger(__name__)


def _write_batch_factory(settings: Settings, report_name: str):
    writer = write_min_max_batch if report_name == "min_max_revenue" else write_report_batch

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        writer(batch_df, batch_id, settings, report_name)

    return write_batch


def main() -> None:
    settings = load_settings()
    LOGGER.info("Starting application: input=%s watermark=%s", settings.input_dir, settings.watermark_duration)

    spark = build_spark(settings)
    try:
        configure_s3a(spark, settings)
        ensure_bucket_exists(settings)

        reference_df = load_reference_paytypes(spark, settings)
        raw_stream = read_transactions_stream(spark, settings)
        cleaned = parse_and_clean_transactions(raw_stream)
        enriched = enrich_with_paytype(cleaned.filter("is_valid"), reference_df)

        reports = {
            "daily_revenue": daily_revenue(enriched, settings),
            "revenue_15min": revenue_per_paytype_15min(enriched, settings),
            "min_max_revenue": revenue_per_paytype_15min(enriched, settings),
            "revenue_count_15min": revenue_and_count_per_paytype_15min(enriched, settings),
        }

        queries = []
        for name, report_df in reports.items():
            LOGGER.info("Starting streaming query: %s (output mode=update)", name)
            query = (
                report_df.writeStream.foreachBatch(_write_batch_factory(settings, name))
                .outputMode("update")
                .option("checkpointLocation", settings.checkpoint_path(name))
                .queryName(name)
                .start()
            )
            queries.append(query)

        LOGGER.info("All %s queries started. Waiting for termination...", len(queries))
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()
        LOGGER.info("Spark session stopped.")


if __name__ == "__main__":
    main()
