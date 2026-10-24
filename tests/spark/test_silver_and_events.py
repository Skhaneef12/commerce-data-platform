"""Mapping, quarantine and streaming transforms on small in-memory DataFrames."""
from __future__ import annotations

import pytest

from commerce_platform.jobs.ingest_crm import split_valid
from commerce_platform.mapping import apply_mapping, load_mappings, split_required
from commerce_platform.transforms import events as ev
from tests.conftest import ts

pytestmark = pytest.mark.spark


def test_orders_mapping_renames_casts_and_cleanses(spark):
    m = load_mappings()["orders"]
    bronze = spark.createDataFrame(
        [(1, 7, ts("2026-10-12 23:30:00"), " paid ", "usd", None, ts("2026-10-12 23:31:00"),
          ts("2026-10-13 00:00:00"), "b1")],
        "ORDER_ID long, CUSTOMER_ID long, ORDER_TS timestamp, STATUS string, CURRENCY string, CHANNEL string, "
        "UPDATED_AT timestamp, _ingested_at timestamp, _batch_id string",
    )
    row = apply_mapping(bronze, m).first()
    assert row.order_id == 1 and row.status == "PAID" and row.currency == "USD"
    assert row.channel == "UNKNOWN"
    assert str(row.order_date) == "2026-10-12"  # UTC date of order_ts
    assert row._batch_id == "b1"               # lineage columns carried through


def test_rows_missing_required_fields_are_quarantined_with_reason(spark):
    m = load_mappings()["orders"]
    bronze = spark.createDataFrame(
        [(1, None, ts("2026-10-12 10:00:00"), "PAID", "USD", "WEB", ts("2026-10-12 10:00:00")),
         (2, 5, ts("2026-10-12 10:00:00"), "PAID", "USD", "WEB", ts("2026-10-12 10:00:00"))],
        "ORDER_ID long, CUSTOMER_ID long, ORDER_TS timestamp, STATUS string, CURRENCY string, CHANNEL string, "
        "UPDATED_AT timestamp",
    )
    good, bad = split_required(apply_mapping(bronze, m), m)
    assert [r.order_id for r in good.collect()] == [2]
    assert bad.first()._reject_reason == "null_customer_id"


def test_crm_rows_split_into_valid_and_quarantine(spark):
    df = spark.createDataFrame(
        [("CRM-1", ts("2026-10-01 00:00:00"), None), ("CRM-2", None, None), (None, None, "bad,row")],
        "crm_id string, last_modified timestamp, _corrupt_record string",
    )
    good, bad = split_valid(df)
    assert [r.crm_id for r in good.collect()] == ["CRM-1"]
    reasons = sorted(r._reject_reason for r in bad.collect())
    assert reasons == ["missing_last_modified", "unparseable"]


def _bronze(spark, values):
    return spark.createDataFrame([(v,) for v in values], "value string")


def test_parse_clicks_drops_malformed(spark):
    out = ev.parse_clicks(_bronze(spark, [
        '{"eventId":"e1","customerId":7,"eventType":"page_view","page":"/","eventTime":"2026-10-12T10:00:00.000Z"}',
        '{"eventId":"e2","customerId":7}',
        "not json",
    ])).collect()
    assert [r.event_id for r in out] == ["e1"]
    assert out[0].event_time == ts("2026-10-12 10:00:00")


def test_parse_order_events_rejects_unknown_status(spark):
    out = ev.parse_order_events(_bronze(spark, [
        '{"eventId":"a","orderId":1,"status":"shipped","eventTime":"2026-10-12T10:00:00Z"}',
        '{"eventId":"b","orderId":1,"status":"TELEPORTED","eventTime":"2026-10-12T10:00:00Z"}',
    ])).collect()
    assert [(r.event_id, r.status) for r in out] == [("a", "SHIPPED")]


def test_sessionize_splits_on_inactivity_gap(spark):
    clicks = spark.createDataFrame(
        [("a", 1, "page_view", "/", ts("2026-10-12 10:00:00")),
         ("b", 1, "add_to_cart", "/", ts("2026-10-12 10:10:00")),
         ("c", 1, "page_view", "/", ts("2026-10-12 10:50:00")),
         ("d", 2, "page_view", "/", ts("2026-10-12 10:05:00"))],
        "event_id string, customer_id long, event_type string, page string, event_time timestamp",
    )
    rows = sorted(ev.sessionize(clicks, "30 minutes", "10 minutes").collect(),
                  key=lambda r: (r.customer_id, r.session_start))
    assert [(r.customer_id, r.event_count) for r in rows] == [(1, 2), (1, 1), (2, 1)]
    assert rows[0].session_end == ts("2026-10-12 10:40:00")
    assert (rows[0].page_views, rows[0].add_to_carts) == (1, 1)


def test_latest_status_per_order_handles_out_of_order_events(spark):
    events = spark.createDataFrame(
        [("e1", 1, "SHIPPED", ts("2026-10-12 12:00:00")), ("e2", 1, "PAID", ts("2026-10-12 09:00:00")),
         ("e3", 2, "PAID", ts("2026-10-12 08:00:00"))],
        "event_id string, order_id long, status string, event_time timestamp",
    )
    got = {r.order_id: r.status for r in ev.latest_status_per_order(events).collect()}
    assert got == {1: "SHIPPED", 2: "PAID"}
