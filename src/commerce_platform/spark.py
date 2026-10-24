"""SparkSession factory.

Locally (and in Docker/Airflow) we build a session with Delta Lake plus the Kafka,
Oracle JDBC and MongoDB connectors, downloaded from Maven on first use.
On Databricks the cluster already provides Spark + Delta, so we just attach.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

from commerce_platform.config import Config

SPARK_VERSION = "3.5.3"
SCALA = "2.12"

CONNECTOR_PACKAGES = [
    f"org.apache.spark:spark-sql-kafka-0-10_{SCALA}:{SPARK_VERSION}",
    "com.oracle.database.jdbc:ojdbc11:23.5.0.24.07",
    f"org.mongodb.spark:mongo-spark-connector_{SCALA}:10.3.0",
]


def on_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def base_builder(app_name: str, master: str | None, shuffle_partitions: int) -> SparkSession.Builder:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Event times are UTC. Never let the machine's timezone shift a date partition.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        # Adaptive Query Execution: coalesces small shuffle partitions, splits skewed
        # join partitions, and switches to broadcast joins at runtime when it can.
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", str(20 * 1024 * 1024))
        # Allow MERGE to add new columns when a source schema evolves.
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if master:
        builder = builder.master(master)
    ivy = os.environ.get("SPARK_IVY_DIR")
    if ivy:
        builder = builder.config("spark.jars.ivy", ivy)  # shared jar cache between runs/containers
    return builder


def get_spark(app_name: str, cfg: Config, with_connectors: bool = True) -> SparkSession:
    if on_databricks():
        return SparkSession.builder.appName(app_name).getOrCreate()

    from delta import configure_spark_with_delta_pip

    builder = base_builder(app_name, cfg.spark.master, cfg.spark.shuffle_partitions)
    extra = CONNECTOR_PACKAGES if with_connectors else []
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
