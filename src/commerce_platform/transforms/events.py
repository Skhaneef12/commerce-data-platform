"""Pure transformations for Kafka events (used by the streaming job and by tests)."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

CLICK_SCHEMA = StructType([
    StructField("eventId", StringType()),
    StructField("customerId", LongType()),
    StructField("eventType", StringType()),
    StructField("page", StringType()),
    StructField("eventTime", TimestampType()),
])

ORDER_EVENT_SCHEMA = StructType([
    StructField("eventId", StringType()),
    StructField("orderId", LongType()),
    StructField("status", StringType()),
    StructField("eventTime", TimestampType()),
])

VALID_ORDER_STATUSES = ("CREATED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED")


def kafka_to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Raw, replayable copy of every Kafka record (value kept as a string)."""
    return kafka_df.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("_ingested_at"),
        F.current_date().alias("_ingest_date"),
    )


def parse_clicks(bronze: DataFrame) -> DataFrame:
    """Raw JSON -> typed clicks, snake_case. Malformed records (null keys) are dropped."""
    return (
        bronze.select(F.from_json("value", CLICK_SCHEMA).alias("e"))
        .select(
            F.col("e.eventId").alias("event_id"),
            F.col("e.customerId").alias("customer_id"),
            F.col("e.eventType").alias("event_type"),
            F.col("e.page").alias("page"),
            F.col("e.eventTime").alias("event_time"),
        )
        .where("event_id IS NOT NULL AND customer_id IS NOT NULL AND event_time IS NOT NULL")
    )


def parse_order_events(bronze: DataFrame) -> DataFrame:
    return (
        bronze.select(F.from_json("value", ORDER_EVENT_SCHEMA).alias("e"))
        .select(
            F.col("e.eventId").alias("event_id"),
            F.col("e.orderId").alias("order_id"),
            F.upper(F.col("e.status")).alias("status"),
            F.col("e.eventTime").alias("event_time"),
        )
        .where("event_id IS NOT NULL AND order_id IS NOT NULL AND event_time IS NOT NULL")
        .where(F.col("status").isin(*VALID_ORDER_STATUSES))
    )


def sessionize(clicks: DataFrame, gap: str, watermark: str) -> DataFrame:
    """Customer sessions: a session closes after `gap` of inactivity.

    The watermark bounds lateness and lets Spark drop finished session state.
    In batch (tests, backfills) withWatermark is a no-op.
    """
    return (
        clicks.withWatermark("event_time", watermark)
        .groupBy("customer_id", F.session_window("event_time", gap).alias("s"))
        .agg(
            F.count(F.lit(1)).alias("event_count"),
            F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).cast("long").alias("page_views"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).cast("long")
            .alias("add_to_carts"),
        )
        .select(
            "customer_id",
            F.col("s.start").alias("session_start"),
            F.col("s.end").alias("session_end"),
            F.to_date(F.col("s.start")).alias("session_date"),
            "event_count",
            "page_views",
            "add_to_carts",
        )
    )


def latest_status_per_order(events: DataFrame) -> DataFrame:
    """Within one micro-batch, keep only the newest event per order."""
    from commerce_platform.io.delta import latest_per_key

    return latest_per_key(events, ["order_id"], "event_time").select(
        "order_id", "status", F.col("event_time").alias("status_ts"), "event_id"
    )
