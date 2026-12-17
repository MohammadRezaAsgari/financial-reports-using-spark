"""Report aggregation definitions.

Implemented in step 2.
"""

from __future__ import annotations

from pyspark.sql import DataFrame


def daily_revenue(df: DataFrame):
    raise NotImplementedError("Report aggregations are implemented in step 2.")


def revenue_per_paytype_15min(df: DataFrame):
    raise NotImplementedError("Report aggregations are implemented in step 2.")


def min_max_revenue_per_paytype_15min(df: DataFrame):
    raise NotImplementedError("Report aggregations are implemented in step 2.")


def revenue_and_count_per_paytype_15min(df: DataFrame):
    raise NotImplementedError("Report aggregations are implemented in step 2.")
