"""Incremental extraction from Oracle over JDBC.

Watermark pattern:
  * each table has an UPDATED_AT column
  * a run extracts rows with  last_watermark < UPDATED_AT <= upper_bound
  * upper_bound = run start minus a safety lag, so rows from transactions that
    commit a little late aren't skipped
  * the new watermark (= upper_bound) is saved only after bronze is written,
    so a failed run is simply retried and picks up the same window again
"""
from __future__ import annotations

from datetime import datetime, timedelta

from pyspark.sql import DataFrame, SparkSession

from commerce_platform.config import OracleConfig

TS_FMT = "%Y-%m-%d %H:%M:%S.%f"


def upper_bound(now: datetime, safety_lag_seconds: int = 120) -> datetime:
    return (now - timedelta(seconds=safety_lag_seconds)).replace(microsecond=0)


def incremental_query(schema: str, table: str, watermark_col: str, since: datetime | None,
                      until: datetime) -> str:
    conds = []
    if since is not None:
        conds.append(f"{watermark_col} > TIMESTAMP '{since.strftime(TS_FMT)}'")
    conds.append(f"{watermark_col} <= TIMESTAMP '{until.strftime(TS_FMT)}'")
    return f"SELECT * FROM {schema}.{table} WHERE {' AND '.join(conds)}"


def _reader(spark: SparkSession, cfg: OracleConfig):
    return (
        spark.read.format("jdbc")
        .option("url", cfg.jdbc_url)
        .option("user", cfg.user)
        .option("password", cfg.password)
        .option("driver", "oracle.jdbc.OracleDriver")
        .option("fetchsize", cfg.fetch_size)  # rows per round trip; the default of 10 is very slow
        .option("sessionInitStatement", "ALTER SESSION SET TIME_ZONE = 'UTC'")
    )


def read_oracle(spark: SparkSession, cfg: OracleConfig, query: str, partition_col: str | None = None,
                num_partitions: int = 4) -> DataFrame:
    """Read a query. For large tables, split it into parallel range reads on a numeric key."""
    if partition_col:
        bounds = (
            _reader(spark, cfg)
            .option("query", f"SELECT MIN({partition_col}) AS LO, MAX({partition_col}) AS HI FROM ({query})")
            .load()
            .first()
        )
        if bounds is not None and bounds["LO"] is not None and bounds["HI"] > bounds["LO"]:
            return (
                _reader(spark, cfg)
                .option("dbtable", f"({query}) src")
                .option("partitionColumn", partition_col)
                .option("lowerBound", int(bounds["LO"]))
                .option("upperBound", int(bounds["HI"]) + 1)
                .option("numPartitions", num_partitions)
                .load()
            )
    return _reader(spark, cfg).option("query", query).load()
