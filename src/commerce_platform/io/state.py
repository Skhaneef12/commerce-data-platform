"""Ingestion watermarks, stored in a small Delta table (<lake>/_state/watermarks).

Delta instead of a local JSON file: it works the same on a laptop and on ADLS,
it's transactional, and its history shows every watermark move.
"""
from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from commerce_platform.io.delta import merge_upsert, read_delta, table_exists

SCHEMA = StructType([
    StructField("source", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("watermark_ts", TimestampType(), True),
    StructField("run_id", StringType(), True),
    StructField("updated_at", TimestampType(), True),
])


def get_watermark(spark: SparkSession, state_root: str, source: str, table: str) -> datetime | None:
    path = f"{state_root}/watermarks"
    if not table_exists(spark, path):
        return None
    row = (
        read_delta(spark, path)
        .where((F.col("source") == source) & (F.col("table_name") == table))
        .select("watermark_ts")
        .first()
    )
    return row["watermark_ts"] if row else None


def set_watermark(spark: SparkSession, state_root: str, source: str, table: str, ts: datetime,
                  run_id: str) -> None:
    df = spark.createDataFrame([(source, table, ts, run_id, datetime.now(timezone.utc))], SCHEMA)
    merge_upsert(spark, df, f"{state_root}/watermarks", keys=["source", "table_name"])
