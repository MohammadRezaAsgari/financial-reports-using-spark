"""Application configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path


def _get_env(name: str, default: str | None = None, required: bool = False) -> str:
    value = os.getenv(name, default)
    if required and (value is None or value == ""):
        raise ValueError(f"Missing required environment variable: {name}")
    return "" if value is None else value


@dataclass(frozen=True)
class Settings:
    # Spark
    spark_master: str
    spark_app_name: str

    # Paths
    input_dir: str
    reference_file: str
    checkpoint_dir: str
    output_dir: str

    # MinIO / S3A
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str
    minio_use_ssl: bool

    # Streaming / domain
    watermark_duration: str
    max_files_per_trigger: int
    # How many millirials equal 1 Toman. Default 10000 based on:
    # 1 Toman = 10 Rials, 1 millirial = 0.001 Rial => 1 Toman = 10,000 millirials.
    revenue_conversion_factor: Decimal

    @property
    def input_path(self) -> str:
        return str(Path(self.input_dir))

    @property
    def reference_path(self) -> str:
        return str(Path(self.reference_file))

    def report_output_path(self, report_name: str) -> str:
        # S3A path inside the configured bucket.
        return f"s3a://{self.minio_bucket}/{report_name}"

    def checkpoint_path(self, report_name: str) -> str:
        return str(Path(self.checkpoint_dir) / report_name)


def load_settings() -> Settings:
    return Settings(
        spark_master=_get_env("SPARK_MASTER", "local[*]"),
        spark_app_name=_get_env("SPARK_APP_NAME", "financial-reports-streaming"),
        input_dir=_get_env("INPUT_DIR", "/data/input"),
        reference_file=_get_env("REFERENCE_FILE", "/data/reference/Ref.xlsx"),
        checkpoint_dir=_get_env("CHECKPOINT_DIR", "/checkpoints"),
        output_dir=_get_env("OUTPUT_DIR", "/data/output"),
        minio_endpoint=_get_env("MINIO_ENDPOINT", "http://minio:9000"),
        minio_access_key=_get_env("MINIO_ACCESS_KEY", "minioadmin"),
        minio_secret_key=_get_env("MINIO_SECRET_KEY", "minioadmin"),
        minio_bucket=_get_env("MINIO_BUCKET", "financial-reports"),
        minio_use_ssl=_get_env("MINIO_USE_SSL", "false").lower() == "true",
        watermark_duration=_get_env("WATERMARK_DURATION", "10 minutes"),
        max_files_per_trigger=int(_get_env("MAX_FILES_PER_TRIGGER", "1")),
        revenue_conversion_factor=Decimal(_get_env("REVENUE_CONVERSION_FACTOR", "10000")),
    )
