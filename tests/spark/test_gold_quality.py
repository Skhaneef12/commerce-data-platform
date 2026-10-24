"""Gold star-schema logic and the data-quality engine."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from commerce_platform.quality.engine import Check, QualityEngine
from commerce_platform.transforms import gold
from tests.conftest import ts

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def star(spark):
    orders = spark.createDataFrame([
        (10, 1, ts("2026-10-01 09:00:00"), date(2026, 10, 1), "PAID", "USD", "WEB", ts("2026-10-01 09:00:00")),
        (11, 1, ts("2026-10-10 09:00:00"), date(2026, 10, 10), "PAID", "EUR", "WEB", ts("2026-10-10 09:00:00")),
        (12, 2, ts("2026-10-10 10:00:00"), date(2026, 10, 10), "CREATED", "USD", "PARTNER",
         ts("2026-10-10 10:00:00")),
    ], "order_id long, customer_id long, order_ts timestamp, order_date date, status string, currency string, "
       "channel string, updated_at timestamp")
    lines = spark.createDataFrame([
        (100, 10, 1, 2, 50.0, 0.0), (101, 11, 1, 1, 100.0, 10.0), (102, 12, 2, 3, 10.0, 0.0),
    ], "order_line_id long, order_id long, product_id long, quantity int, unit_price double, discount_pct double")
    status = spark.createDataFrame([
        (12, "CANCELLED", ts("2026-10-10 12:00:00"), "e1"),   # newer than the ERP row -> wins
        (10, "CREATED", ts("2026-09-30 00:00:00"), "e0"),     # older than the ERP row -> ignored
    ], "order_id long, status string, status_ts timestamp, event_id string")
    xref = spark.createDataFrame([("ERP", "1", "MC-E1"), ("ERP", "2", "MC-E2")],
                                 "source_system string, source_id string, master_customer_id string")
    dim_customer = spark.createDataFrame([
        (111, "MC-E1", "SMB", ts("1900-01-01 00:00:00"), ts("2026-10-05 00:00:00"), False),
        (112, "MC-E1", "ENTERPRISE", ts("2026-10-05 00:00:00"), None, True),
        (221, "MC-E2", "CONSUMER", ts("1900-01-01 00:00:00"), None, True),
    ], "customer_sk long, master_customer_id string, segment string, valid_from timestamp, valid_to timestamp, "
       "is_current boolean")
    products = spark.createDataFrame([(1, "Networking"), (2, "Cloud")], "product_id long, category string") \
        .selectExpr("product_id", "product_id AS product_sk", "category")
    fact = gold.fact_order_lines(orders, lines, status, xref, dim_customer, products)
    return {r.order_line_id: r for r in fact.collect()}, fact


def test_point_in_time_join_picks_customer_version_valid_at_order_time(star):
    rows, _ = star
    assert rows[100].customer_sk == 111   # Oct 1: customer was SMB
    assert rows[101].customer_sk == 112   # Oct 10: customer had become ENTERPRISE


def test_streaming_status_overrides_only_when_newer(star):
    rows, _ = star
    assert rows[102].order_status == "CANCELLED" and rows[102].is_cancelled
    assert rows[100].order_status == "PAID"


def test_amounts_discounts_and_fx(star):
    rows, _ = star
    r = rows[101]
    assert float(r.gross_amount) == 100.0 and float(r.discount_amount) == 10.0 and float(r.net_amount) == 90.0
    assert float(r.net_amount_usd) == pytest.approx(90 * gold.FX_TO_USD["EUR"], abs=0.01)
    assert rows[100].date_key == 20261001 and rows[100].category == "Networking"


def test_daily_revenue_excludes_cancelled_orders(star):
    _, fact = star
    agg = {(str(r.order_date), r.channel): r for r in gold.agg_daily_revenue(fact).collect()}
    partner = agg[("2026-10-10", "PARTNER")]
    assert partner.orders == 0 and partner.cancelled_orders == 1 and float(partner.net_revenue_usd) == 0


def test_customer_360_rolls_up_per_master_customer(spark, star):
    _, fact = star
    master = spark.createDataFrame(
        [("MC-E1", "Ana", "Silva", "a@x.com", "5551234567", "US", "ENTERPRISE", True)],
        "master_customer_id string, first_name string, last_name string, email string, phone string, "
        "country_code string, segment string, is_erp_customer boolean")
    subs = spark.createDataFrame([(1, "ACTIVE", 25.0), (1, "CANCELLED", 99.0)],
                                 "customer_id long, status string, mrr double")
    quotes = spark.createDataFrame([(1, "OPEN"), (1, "EXPIRED")], "customer_id long, status string")
    sessions = spark.createDataFrame([(1, date(2026, 10, 9)), (1, date(2026, 8, 1))],
                                     "customer_id long, session_date date")
    xref = spark.createDataFrame([("ERP", "1", "MC-E1")], "source_system string, source_id string, "
                                                         "master_customer_id string")
    r = gold.customer_360(master, fact, subs, quotes, sessions, xref, date(2026, 10, 10)).first()
    assert r.lifetime_orders == 2 and r.active_subscriptions == 1 and float(r.mrr) == 25.0
    assert r.open_quotes == 1 and r.sessions_30d == 1
    assert str(r.last_order_date) == "2026-10-10"


def test_dim_date_flags_weekends(spark):
    d = {str(r.date): r for r in gold.dim_date(spark, date(2026, 10, 10), date(2026, 10, 12)).collect()}
    assert d["2026-10-10"].is_weekend and not d["2026-10-12"].is_weekend   # Sat / Mon
    assert d["2026-10-12"].date_key == 20261012


def test_scd2_input_backdates_first_version_only(spark):
    master = spark.createDataFrame([("MC-E1", ts("2026-10-05 00:00:00")), ("MC-E9", ts("2026-10-06 00:00:00"))],
                                   "master_customer_id string, updated_at timestamp")
    for c in [*gold.CUSTOMER_TRACKED_COLS, "is_erp_customer", "source_record_count"]:
        master = master.withColumn(c, master.master_customer_id)
    existing = spark.createDataFrame([("MC-E1",)], "master_customer_id string")
    got = {r.master_customer_id: r.effective_ts for r in gold.customer_scd2_input(master, existing).collect()}
    assert got["MC-E1"] == ts("2026-10-05 00:00:00")      # known customer: change effective now
    assert got["MC-E9"] == ts("1900-01-01 00:00:00")      # new customer: valid for all history


# ---------------------------------------------------------------- quality engine

@pytest.fixture(scope="module")
def tables(spark):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    orders = spark.createDataFrame(
        [(1, 1, "PAID", 2, now), (2, 1, "PAID", 1, now), (3, 9, "BOGUS", 5, now), (3, 2, None, 0, now)],
        "order_id long, customer_id long, status string, quantity int, updated_at timestamp")
    customers = spark.createDataFrame([(1,), (2,)], "customer_id long")
    stale = spark.createDataFrame([(now - timedelta(hours=50),)], "updated_at timestamp")
    return {"silver.orders": orders, "silver.customers": customers, "silver.stale": stale}


def run(spark, tables, *checks):
    engine = QualityEngine(spark, tables.__getitem__, "test-run")
    results = [r for r in engine.run(list(checks)) if r.check_type != "row_count_snapshot"]
    return {r.check: r for r in results}


def test_thresholds_decide_pass_or_fail(spark, tables):
    res = run(spark, tables,
              Check("silver.orders", "accepted_values", column="status", values=["PAID"], threshold=0.6),
              Check("silver.orders", "accepted_values", column="status", values=["PAID"], threshold=0.9,
                    name="strict_status"),
              Check("silver.orders", "not_null", column="status", threshold=0.7))
    assert res["accepted_values:status"].passed          # 3 of 4 pass (null allowed) = 0.75 >= 0.6
    assert not res["strict_status"].passed                # 0.75 < 0.9
    assert res["not_null:status"].passed                  # 0.75 >= 0.7


def test_unique_range_referential_rowcount(spark, tables):
    res = run(spark, tables,
              Check("silver.orders", "unique", columns=["order_id"]),
              Check("silver.orders", "range", column="quantity", min=1, max=4),
              Check("silver.orders", "referential", column="customer_id", ref_table="silver.customers",
                    ref_column="customer_id"),
              Check("silver.orders", "row_count", min=1))
    assert not res["unique:order_id"].passed and res["unique:order_id"].pass_ratio == 0.75
    assert res["range:quantity"].pass_ratio == 0.5
    assert res["referential:customer_id"].pass_ratio == 0.75   # customer 9 is an orphan
    assert res["row_count:table"].passed


def test_freshness_and_severity(spark, tables):
    res = run(spark, tables,
              Check("silver.stale", "freshness", column="updated_at", max_age_hours=24, severity="warn"))
    r = res["freshness:updated_at"]
    assert not r.passed and r.severity == "warn"
    assert QualityEngine.failures(list(res.values()), "error") == []
