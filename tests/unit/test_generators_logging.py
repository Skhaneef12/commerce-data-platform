"""Synthetic data realism, Oracle seed helpers, logging and metrics."""
from __future__ import annotations

import json
import logging
import random
from collections import Counter
from datetime import date, datetime

from commerce_platform.generators import synthetic as syn
from commerce_platform.generators.oracle_seed import bind_types, ddl_statements
from commerce_platform.log import JsonFormatter
from commerce_platform.metrics import JobMetrics

NOW = datetime(2026, 10, 12, 12, 0, 0)


def test_generation_is_deterministic():
    a = syn.make_customers(50, NOW, random.Random(1))
    b = syn.make_customers(50, NOW, random.Random(1))
    assert a == b


def test_orders_are_skewed_towards_whales():
    rng = random.Random(7)
    customers = syn.make_customers(400, NOW, rng)
    ids = [c["customer_id"] for c in customers]
    orders, lines = syn.make_orders(5000, ids, syn.make_products(NOW), NOW, 30, rng)
    whales = set(ids[: len(ids) // 20])
    share = sum(1 for o in orders if o["customer_id"] in whales) / len(orders)
    assert 0.25 < share < 0.45, share
    assert {line["order_id"] for line in lines} == {o["order_id"] for o in orders}


def test_crm_overlaps_erp_with_messy_values():
    rng = random.Random(3)
    customers = syn.make_customers(300, NOW, rng)
    crm = syn.crm_records(customers, random.Random(4), date(2026, 10, 12))
    emails = Counter("upper" if r["email"] and r["email"] != r["email"].strip().lower() else
                     "missing" if r["email"] is None else "clean" for r in crm)
    assert emails["upper"] > 0 and emails["missing"] > 0
    assert len({r["crm_id"] for r in crm}) == len(crm)
    assert sum(1 for r in crm if "prospect.example" in (r["email"] or "")) == 40


def test_phone_formats_vary_but_share_digits():
    digits = "5551234567"
    formatted = {syn.format_phone(digits, s) for s in range(4)}
    assert len(formatted) == 4
    assert all("".join(ch for ch in f if ch.isdigit()).endswith(digits) for f in formatted)


def test_ddl_has_seven_tables_and_indexes():
    stmts = ddl_statements()
    assert sum(s.startswith("CREATE TABLE") for s in stmts) == 7
    assert sum(s.startswith("CREATE INDEX") for s in stmts) == 3


def test_bind_types_look_past_leading_nulls():
    import oracledb

    types = bind_types([{"end_date": None, "id": 1}, {"end_date": date(2026, 1, 1), "id": 2}])
    assert types["end_date"] == oracledb.DB_TYPE_DATE
    assert types["id"] == oracledb.DB_TYPE_NUMBER


def test_json_log_line_has_static_and_extra_fields():
    fmt = JsonFormatter({"job": "build_silver", "env": "dev"})
    rec = logging.makeLogRecord({"msg": "merged", "levelname": "INFO", "name": "x"})
    rec.table, rec.rows = "silver.orders", 12
    out = json.loads(fmt.format(rec))
    assert out["job"] == "build_silver" and out["table"] == "silver.orders" and out["rows"] == 12
    assert out["ts"].endswith("Z")


def test_metrics_push_is_noop_when_disabled():
    m = JobMetrics(job="t", enabled=False, pushgateway="nowhere:1")
    m.rows.labels(job="t", table="x").set(5)
    m.push()  # must not raise or try to connect
