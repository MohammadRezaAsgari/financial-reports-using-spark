"""Local development sinks used before the MinIO sink is added."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame

from src.aggregations.reports import min_max_from_15min_revenue


def _write_csv(df: DataFrame, base_dir: str, report_name: str, batch_id: int) -> None:
    # Update mode can trigger a follow-up batch with no changed rows; do not
    # create empty report directories for those triggers.
    if df.limit(1).count() == 0:
        return

    path = Path(base_dir) / report_name / f"batch-{batch_id:010d}"
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(str(path))
    )


def write_report_batch(df: DataFrame, batch_id: int, base_dir: str, report_name: str) -> None:
    """Write a micro-batch as a unique CSV part directory.

    A unique batch directory avoids overwriting previous results. The checkpoint
    prevents the same batch id from being written twice after a restart.
    """
    _write_csv(df, base_dir, report_name, batch_id)


def write_min_max_batch(df: DataFrame, batch_id: int, base_dir: str, report_name: str) -> None:
    """Derive the min/max report from a micro-batch of 15-minute revenues."""
    _write_csv(min_max_from_15min_revenue(df), base_dir, report_name, batch_id)
