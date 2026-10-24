"""Shared fixtures.

One local SparkSession for the whole test run. Delta Lake jars are downloaded
from Maven on first use. Set SPARK_DELTA_TESTS=0 to run without them (Delta
tests are then skipped), e.g. on a machine without internet access.
"""
from __future__ import annotations

import os
import sys
import time
from datetime import datetime

import pytest

os.environ["TZ"] = "UTC"
time.tzset()
# Spark's Python workers must use the same interpreter as the test process.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

DELTA = os.environ.get("SPARK_DELTA_TESTS", "1") == "1"


def pytest_collection_modifyitems(config, items):
    if DELTA:
        return
    skip = pytest.mark.skip(reason="SPARK_DELTA_TESTS=0")
    for item in items:
        if "delta" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    from commerce_platform.spark import base_builder

    if DELTA:
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(base_builder("tests", "local[2]", 2))
    else:
        builder = (
            SparkSession.builder.appName("tests").master("local[2]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
        )
    session = builder.config("spark.ui.enabled", "false").getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def ts(s: str) -> datetime:
    return datetime.fromisoformat(s)
