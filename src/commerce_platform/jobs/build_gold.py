"""Silver -> gold star schema and aggregates.

    commerce-job build_gold --env dev --date 2026-10-12 [--lookback-days 3] [--full]

Facts are rebuilt for the window [date - lookback, date] with replaceWhere, so
late-arriving lines and status changes in that window are picked up and re-runs
are idempotent. --full rebuilds every order date.
"""
from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import functions as F

from commerce_platform.io.delta import overwrite_partitions, read_delta, scd2_merge, table_exists
from commerce_platform.jobs.base import JobContext, job_context
from commerce_platform.transforms import gold


def optional(ctx: JobContext, name: str):
    path = ctx.table(name)
    return read_delta(ctx.spark, path) if table_exists(ctx.spark, path) else None


def build_dims(ctx: JobContext) -> None:
    spark = ctx.spark
    orders = read_delta(spark, ctx.table("silver.orders"))
    bounds = orders.agg(F.min("order_date").alias("lo")).first()
    start = bounds["lo"] or ctx.run_date
    gold.dim_date(spark, date(start.year, 1, 1), date(ctx.run_date.year + 1, 12, 31)) \
        .write.format("delta").mode("overwrite").save(ctx.table("gold.dim_date"))

    gold.dim_product(read_delta(spark, ctx.table("silver.products"))) \
        .write.format("delta").mode("overwrite").save(ctx.table("gold.dim_product"))

    dim_customer_path = ctx.table("gold.dim_customer")
    existing = read_delta(spark, dim_customer_path) if table_exists(spark, dim_customer_path) else None
    updates = gold.customer_scd2_input(read_delta(spark, ctx.table("silver.customer_master")), existing)
    scd2_merge(spark, updates, dim_customer_path, key="master_customer_id",
               tracked_cols=gold.CUSTOMER_TRACKED_COLS, effective_col="effective_ts", sk_col="customer_sk")
    current = read_delta(spark, dim_customer_path).where("is_current").count()
    ctx.record_rows("gold.dim_customer(current)", current)


def build_facts(ctx: JobContext) -> list[str]:
    spark = ctx.spark
    orders = read_delta(spark, ctx.table("silver.orders"))
    if ctx.args.full:
        dates = [r["order_date"].isoformat() for r in orders.select("order_date").distinct().collect()]
    else:
        dates = [(ctx.run_date - timedelta(days=i)).isoformat() for i in range(ctx.args.lookback_days + 1)]

    window_orders = orders.where(F.col("order_date").isin(dates))  # partition pruning on order_date
    fact = gold.fact_order_lines(
        window_orders,
        read_delta(spark, ctx.table("silver.order_lines")),
        optional(ctx, "silver.order_status"),
        read_delta(spark, ctx.table("silver.customer_xref")),
        read_delta(spark, ctx.table("gold.dim_customer")),
        read_delta(spark, ctx.table("gold.dim_product")),
    ).cache()

    present = [r["order_date"].isoformat() for r in fact.select("order_date").distinct().collect()]
    overwrite_partitions(fact, ctx.table("gold.fact_order_lines"), "order_date", present)
    overwrite_partitions(gold.agg_daily_revenue(fact), ctx.table("gold.agg_daily_revenue"), "order_date",
                         present)
    ctx.record_rows("gold.fact_order_lines", fact.count())
    fact.unpersist()
    return present


def build_customer_360(ctx: JobContext) -> None:
    spark = ctx.spark
    c360 = gold.customer_360(
        read_delta(spark, ctx.table("silver.customer_master")),
        read_delta(spark, ctx.table("gold.fact_order_lines")),
        read_delta(spark, ctx.table("silver.subscriptions")),
        read_delta(spark, ctx.table("silver.quotes")),
        optional(ctx, "silver.customer_sessions"),
        read_delta(spark, ctx.table("silver.customer_xref")),
        ctx.run_date,
    )
    c360.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(ctx.table("gold.customer_360"))
    ctx.record_rows("gold.customer_360", read_delta(spark, ctx.table("gold.customer_360")).count())


def main(argv=None) -> None:
    extra = [
        (("--lookback-days",), {"type": int, "default": 3}),
        (("--full",), {"action": "store_true"}),
    ]
    with job_context("build_gold", argv, extra, with_connectors=False) as ctx:
        build_dims(ctx)
        dates = build_facts(ctx)
        build_customer_360(ctx)
        ctx.log.info("gold built", extra={"fact_dates": sorted(dates)})


if __name__ == "__main__":
    main()

