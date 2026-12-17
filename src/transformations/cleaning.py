"""Data cleaning and normalization for transaction records."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T


def parse_and_clean_transactions(df: DataFrame) -> DataFrame:
    """Parse CSV fields into typed columns and mark invalid rows.

    Invalid rows are retained and flagged with `is_valid`/`dq_issues`; they are
    not silently discarded. Original values remain in the raw columns for
    debugging.
    """
    parsed = (
        df.withColumn("raw_RECORD_DATE", F.col("RECORD_DATE"))
        .withColumn("raw_PAYTYPE_515", F.col("PAYTYPE_515"))
        .withColumn("raw_DEBIT_AMOUNT_42", F.col("DEBIT_AMOUNT_42").cast("string"))
        .withColumn("RECORD_DATE", F.to_timestamp(F.col("RECORD_DATE"), "yyyy/MM/dd HH:mm:ss"))
        .withColumn("PAYTYPE_515", F.trim(F.col("PAYTYPE_515").cast("string")))
        .withColumn("DEBIT_AMOUNT_42", F.col("DEBIT_AMOUNT_42").cast(T.DecimalType(18, 6)))
    )

    dq_issues = F.array_remove(
        F.array(
            F.when(F.col("raw_RECORD_DATE").isNull(), F.lit("missing_record_date")),
            F.when(
                F.col("RECORD_DATE").isNull() & F.col("raw_RECORD_DATE").isNotNull(),
                F.lit("invalid_record_date"),
            ),
            F.when(F.col("PAYTYPE_515").isNull() | (F.col("PAYTYPE_515") == ""), F.lit("missing_paytype")),
            F.when(
                F.col("raw_DEBIT_AMOUNT_42").isNull() | (F.col("raw_DEBIT_AMOUNT_42") == ""),
                F.lit("missing_debit_amount"),
            ),
            F.when(
                F.col("DEBIT_AMOUNT_42").isNull() & F.col("raw_DEBIT_AMOUNT_42").isNotNull(),
                F.lit("invalid_debit_amount"),
            ),
            F.when(F.col("DEBIT_AMOUNT_42") < F.lit(0), F.lit("negative_debit_amount")),
        ),
        None,
    )

    return (
        parsed.withColumn("dq_issues", dq_issues)
        .withColumn("is_valid", F.size(F.col("dq_issues")) == 0)
    )
