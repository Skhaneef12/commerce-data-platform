"""Delta Lake write patterns: idempotent MERGE, SCD2, partition overwrite, watermarks.

Needs the Delta jars (downloaded from Maven), so these run in CI by default.
"""
from __future__ import annotations

import pytest

from commerce_platform.io.delta import merge_upsert, overwrite_partitions, read_delta, scd2_merge
from commerce_platform.io.state import get_watermark, set_watermark
from tests.conftest import ts

pytestmark = [pytest.mark.spark, pytest.mark.delta]

SCHEMA = "id long, status string, updated_at timestamp"


def rows(spark, path):
    return {r.id: (r.status, r.updated_at) for r in read_delta(spark, path).collect()}


def test_merge_upsert_newest_wins_and_is_idempotent(spark, tmp_path):
    path = str(tmp_path / "orders")
    merge_upsert(spark, spark.createDataFrame([(1, "CREATED", ts("2026-10-01 10:00:00"))], SCHEMA), path,
                 ["id"], "updated_at")
    batch = spark.createDataFrame([
        (1, "PAID", ts("2026-10-02 10:00:00")),      # newer -> update
        (1, "SHIPPED", ts("2026-10-03 10:00:00")),   # even newer, same batch -> this one wins
        (2, "CREATED", ts("2026-10-02 11:00:00")),   # new key -> insert
    ], SCHEMA)
    merge_upsert(spark, batch, path, ["id"], "updated_at")
    assert rows(spark, path)[1][0] == "SHIPPED" and rows(spark, path)[2][0] == "CREATED"

    stale = spark.createDataFrame([(1, "PAID", ts("2026-10-02 10:00:00"))], SCHEMA)  # replay of old data
    merge_upsert(spark, stale, path, ["id"], "updated_at")
    merge_upsert(spark, batch, path, ["id"], "updated_at")                         # replay whole batch
    assert rows(spark, path) == {1: ("SHIPPED", ts("2026-10-03 10:00:00")),
                                 2: ("CREATED", ts("2026-10-02 11:00:00"))}


def test_overwrite_partitions_only_touches_given_dates(spark, tmp_path):
    path = str(tmp_path / "fact")
    df = spark.createDataFrame([("2026-10-01", 1), ("2026-10-02", 2)], "d string, v int")
    overwrite_partitions(df, path, "d", ["2026-10-01", "2026-10-02"])
    overwrite_partitions(spark.createDataFrame([("2026-10-02", 99)], "d string, v int"), path, "d",
                         ["2026-10-02"])
    got = {r.d: r.v for r in read_delta(spark, path).collect()}
    assert got == {"2026-10-01": 1, "2026-10-02": 99}


def test_scd2_creates_versions_only_on_change(spark, tmp_path):
    path = str(tmp_path / "dim_customer")
    s = "master_customer_id string, segment string, email string, effective_ts timestamp"

    def load(data):
        scd2_merge(spark, spark.createDataFrame(data, s), path, key="master_customer_id",
                   tracked_cols=["segment", "email"], effective_col="effective_ts", sk_col="customer_sk")

    load([("MC-1", "SMB", "a@x.com", ts("1900-01-01 00:00:00")),
          ("MC-2", "CONSUMER", "b@x.com", ts("1900-01-01 00:00:00"))])
    load([("MC-1", "ENTERPRISE", "a@x.com", ts("2026-10-05 00:00:00")),   # changed -> new version
          ("MC-2", "CONSUMER", "b@x.com", ts("2026-10-05 00:00:00"))])    # unchanged -> nothing
    load([("MC-1", "ENTERPRISE", "a@x.com", ts("2026-10-06 00:00:00"))])  # re-run -> nothing

    dim = read_delta(spark, path)
    assert dim.count() == 3
    mc1 = sorted(dim.where("master_customer_id = 'MC-1'").collect(), key=lambda r: r.valid_from)
    assert [(r.segment, r.is_current) for r in mc1] == [("SMB", False), ("ENTERPRISE", True)]
    assert mc1[0].valid_to == mc1[1].valid_from == ts("2026-10-05 00:00:00")
    assert mc1[1].valid_to is None
    assert dim.select("customer_sk").distinct().count() == 3
    assert dim.where("is_current").count() == 2


def test_watermark_roundtrip(spark, tmp_path):
    root = str(tmp_path / "_state")
    assert get_watermark(spark, root, "oracle", "orders") is None
    set_watermark(spark, root, "oracle", "orders", ts("2026-10-12 09:58:00"), "run1")
    set_watermark(spark, root, "oracle", "orders", ts("2026-10-12 10:58:00"), "run2")
    set_watermark(spark, root, "oracle", "customers", ts("2026-10-12 08:00:00"), "run2")
    assert get_watermark(spark, root, "oracle", "orders") == ts("2026-10-12 10:58:00")
    assert get_watermark(spark, root, "oracle", "customers") == ts("2026-10-12 08:00:00")
