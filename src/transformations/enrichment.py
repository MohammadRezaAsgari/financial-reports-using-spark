"""Reference enrichment for transactions."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LOGGER = logging.getLogger(__name__)


def enrich_with_paytype(transactions: DataFrame, paytype_ref: DataFrame) -> DataFrame:
    """Left-join transactions to the reference mapping.

    Unknown/unmapped PAYTYPE_515 values are preserved. They receive a readable
    label so reports can still include them without crashing or silently dropping.
    """
    joined = transactions.join(
        paytype_ref,
        transactions["PAYTYPE_515"] == paytype_ref["PayType"],
        "left",
    )

    joined = joined.drop("PayType")
    joined = joined.withColumn(
        "PayType_Label",
        F.when(
            F.col("PayType_Label").isNull(),
            F.when(
                F.col("PAYTYPE_515").isNull() | (F.trim(F.col("PAYTYPE_515")) == ""),
                F.lit("Unknown"),
            ).otherwise(F.concat(F.lit("Unknown ("), F.col("PAYTYPE_515"), F.lit(")"))),
        ).otherwise(F.col("PayType_Label")),
    )
    joined = joined.withColumn("is_paytype_mapped", ~F.col("PayType_Label").startswith("Unknown"))

    return joined
