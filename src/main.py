"""Entry point for the financial reports streaming pipeline."""

from __future__ import annotations

import logging
import sys

from src.config import load_settings
from src.ingestion.source import build_spark, load_reference_paytypes, read_transactions_stream
from src.transformations.cleaning import parse_and_clean_transactions
from src.transformations.enrichment import enrich_with_paytype

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    stream=sys.stdout,
)
LOGGER = logging.getLogger(__name__)


def main() -> None:
    settings = load_settings()
    LOGGER.info("Starting application with settings: input=%s reference=%s", settings.input_dir, settings.reference_file)

    spark = build_spark(settings)
    try:
        reference_df = load_reference_paytypes(spark, settings)
        raw_stream = read_transactions_stream(spark, settings)
        cleaned = parse_and_clean_transactions(raw_stream)
        enriched = enrich_with_paytype(cleaned.filter("is_valid"), reference_df)

        LOGGER.info("Base streaming pipeline initialized. Invalid rows remain flagged with dq_issues.")
        LOGGER.info("Next steps: add report aggregations and MinIO sinks.")
        LOGGER.info("Spark version: %s", spark.version)
    finally:
        spark.stop()
        LOGGER.info("Spark session stopped.")


if __name__ == "__main__":
    main()
