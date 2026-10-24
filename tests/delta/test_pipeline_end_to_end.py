"""End-to-end on a temporary lake: synthetic sources -> bronze -> silver -> MDM -> gold -> quality.

Runs the real job modules (same code Airflow runs), with sources written
straight to bronze instead of Oracle/Kafka so no services are needed.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import functions as F

from commerce_platform.generators import synthetic as syn
from commerce_platform.io.delta import read_delta

pytestmark = [pytest.mark.spark, pytest.mark.delta]


def to_df(spark, rows, upper=False):
    """DataFrame with an explicit schema, so all-null columns (e.g. VALID_TO) still get a type."""
    from datetime import date as _date

    def ddl(v):
        if isinstance(v, datetime):
            return "timestamp"
        if isinstance(v, _date):
            return "date"
        if isinstance(v, bool):
            return "boolean"
        if isinstance(v, int):
            return "long"
        if isinstance(v, float):
            return "double"
        return "string"

    cols = list(rows[0])
    types = [ddl(next((r[c] for r in rows if r[c] is not None), "")) for c in cols]
    names = [c.upper() if upper else c for c in cols]
    schema = ", ".join(f"{n} {t}" for n, t in zip(names, types, strict=True))
    return spark.createDataFrame([tuple(r[c] for c in cols) for r in rows], schema)


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory, monkeypatch_module):
    root = tmp_path_factory.mktemp("lake")
    monkeypatch_module.setenv("LAKE_ROOT", str(root))
    monkeypatch_module.setenv("METRICS_ENABLED", "false")
    monkeypatch_module.setenv("SPARK_MASTER", "local[2]")

    now = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    rng = random.Random(42)
    customers = syn.make_customers(300, now, rng)
    products = syn.make_products(now)
    ids = [c["customer_id"] for c in customers]
    orders, lines = syn.make_orders(3000, ids, products, now, 10, rng)
    tables = {
        "customers": customers, "products": products, "price_list": syn.make_price_list(products, now),
        "orders": orders, "order_lines": lines, "quotes": syn.make_quotes(200, ids, products, now, rng),
        "subscriptions": syn.make_subscriptions(100, ids, products, now, rng),
    }
    meta = {"_source": F.lit("test"), "_batch_id": F.lit("t1"), "_ingested_at": F.current_timestamp(),
            "_ingest_date": F.current_date()}
    for name, data in tables.items():
        df = to_df(spark, data, upper=True)
        for c, t in df.dtypes:
            if t == "double" and c in ("LIST_PRICE", "UNIT_PRICE", "QUOTED_PRICE", "MRR"):
                df = df.withColumn(c, F.col(c).cast("decimal(12,2)"))
        df.withColumns(meta).write.format("delta").save(f"{root}/bronze/oracle_{name}")

    crm = syn.crm_records(customers, random.Random(7), now.date())
    (to_df(spark, crm).withColumn("last_modified", F.to_timestamp("last_modified"))
     .withColumn("_source_file", F.lit("crm_customers_test.csv")).withColumns(meta)
     .write.format("delta").save(f"{root}/bronze/crm_customers"))
    return root, now


@pytest.fixture(scope="module")
def monkeypatch_module():
    mp = pytest.MonkeyPatch()
    yield mp
    mp.undo()


def run_job(module, *args):
    import importlib

    importlib.import_module(f"commerce_platform.jobs.{module}").main(["--env", "dev", *args])


def test_full_pipeline(spark, lake):
    root, now = lake
    day = (now - timedelta(days=1)).date().isoformat()
    today = now.date().isoformat()

    run_job("build_silver", "--date", today)
    assert read_delta(spark, f"{root}/silver/orders").count() == 3000

    run_job("build_mdm")
    master = read_delta(spark, f"{root}/silver/customer_master")
    erp_and_crm = read_delta(spark, f"{root}/silver/customers").count() + \
        read_delta(spark, f"{root}/silver/crm_customers").count()
    assert master.count() < erp_and_crm                       # duplicates were merged
    assert master.where("is_erp_customer").count() == 300     # every ERP customer survives exactly once

    run_job("run_quality", "--layer", "silver", "--date", day)

    run_job("build_gold", "--date", today, "--full")
    fact = read_delta(spark, f"{root}/gold/fact_order_lines")
    assert fact.count() == read_delta(spark, f"{root}/silver/order_lines").count()
    assert fact.where("customer_sk IS NULL OR master_customer_id IS NULL").count() == 0
    assert read_delta(spark, f"{root}/gold/customer_360").count() == master.count()

    run_job("run_quality", "--layer", "gold", "--date", day)

    # Idempotency: re-running silver and gold changes nothing.
    before = fact.agg(F.sum("net_amount_usd")).first()[0]
    run_job("build_silver", "--date", today)
    run_job("build_gold", "--date", today, "--full")
    after = read_delta(spark, f"{root}/gold/fact_order_lines").agg(F.sum("net_amount_usd")).first()[0]
    assert before == after
