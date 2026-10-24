"""Gold layer: star schema + serving aggregates.

  dim_date            calendar
  dim_product         SCD1 (current state only)
  dim_customer        SCD2 from the MDM golden record (history of segment/email/... changes)
  fact_order_lines    grain = one order line; joins the customer version valid *at order time*
  agg_daily_revenue   date x category x channel
  customer_360        one document per master customer -> MongoDB

Currency is normalized to USD with a fixed rate table (a real platform would join
a daily FX rates table the same way).
"""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

FX_TO_USD = {"USD": 1.0, "EUR": 1.09}
BEGINNING_OF_TIME = "1900-01-01 00:00:00"
CUSTOMER_TRACKED_COLS = ["first_name", "last_name", "email", "phone", "country_code", "segment"]


def fx_rate(currency_col: str) -> F.Column:
    expr = F.lit(None).cast("decimal(10,4)")
    for cur, rate in FX_TO_USD.items():
        expr = F.when(F.col(currency_col) == cur, F.lit(rate).cast("decimal(10,4)")).otherwise(expr)
    return expr


def dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    return (
        spark.sql(f"SELECT explode(sequence(date'{start}', date'{end}', interval 1 day)) AS date")
        .select(
            F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"),
            F.dayofmonth("date").alias("day"),
            F.date_format("date", "EEEE").alias("day_name"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        )
    )


def dim_product(products: DataFrame) -> DataFrame:
    return products.select(
        F.col("product_id").alias("product_sk"), "product_id", "sku", "product_name", "category",
        "list_price", "is_active", "updated_at",
    )


def customer_scd2_input(master: DataFrame, existing_keys: DataFrame | None) -> DataFrame:
    """Golden records ready for scd2_merge.

    A customer's first version is effective from the beginning of time, so orders
    placed before the record was last touched still find a customer version.
    Later versions start at the golden record's updated_at.
    """
    cols = ["master_customer_id", *CUSTOMER_TRACKED_COLS, "is_erp_customer", "source_record_count"]
    if existing_keys is None:
        return master.select(*cols, F.lit(BEGINNING_OF_TIME).cast("timestamp").alias("effective_ts"))
    known = existing_keys.select("master_customer_id").distinct().withColumn("_known", F.lit(True))
    return (
        master.join(known, "master_customer_id", "left")
        .select(*cols, F.when(F.col("_known"), F.col("updated_at"))
                .otherwise(F.lit(BEGINNING_OF_TIME).cast("timestamp")).alias("effective_ts"))
    )


def fact_order_lines(
    orders: DataFrame,
    lines: DataFrame,
    order_status: DataFrame | None,
    xref: DataFrame,
    dim_customer: DataFrame,
    dim_prod: DataFrame,
) -> DataFrame:
    o = orders.alias("o")
    if order_status is not None:
        # The streaming status feed is fresher than the nightly ERP extract when it's newer.
        o = o.join(order_status.select("order_id", F.col("status").alias("stream_status"), "status_ts"),
                   "order_id", "left").withColumn(
            "status", F.when(F.col("status_ts") > F.col("updated_at"), F.col("stream_status"))
            .otherwise(F.col("status")))

    erp_xref = xref.where(F.col("source_system") == "ERP").select(
        F.col("source_id").cast("long").alias("customer_id"), "master_customer_id")

    cust = dim_customer.select("customer_sk", "master_customer_id", "valid_from", "valid_to")
    base = (
        lines.select("order_line_id", "order_id", "product_id", "quantity", "unit_price", "discount_pct")
        .join(o.select("order_id", "customer_id", "order_ts", "order_date", "status", "currency", "channel"),
              "order_id")
        .join(erp_xref, "customer_id", "left")
    )
    # Point-in-time (as-of) join: the customer version valid when the order was placed.
    pit = base.join(
        cust,
        (base.master_customer_id == cust.master_customer_id)
        & (base.order_ts >= cust.valid_from)
        & (cust.valid_to.isNull() | (base.order_ts < cust.valid_to)),
        "left",
    ).drop(cust.master_customer_id)

    gross = F.col("quantity") * F.col("unit_price")
    discount = gross * F.col("discount_pct") / F.lit(100)
    return (
        # dim_product is tiny: broadcast it instead of shuffling the big fact side.
        pit.join(F.broadcast(dim_prod.select("product_id", "product_sk", "category")), "product_id", "left")
        .select(
            "order_line_id", "order_id", "order_date",
            F.date_format("order_date", "yyyyMMdd").cast("int").alias("date_key"),
            "customer_sk", "master_customer_id", "product_sk", "category",
            "quantity", "unit_price",
            gross.cast("decimal(14,2)").alias("gross_amount"),
            discount.cast("decimal(14,2)").alias("discount_amount"),
            (gross - discount).cast("decimal(14,2)").alias("net_amount"),
            ((gross - discount) * fx_rate("currency")).cast("decimal(14,2)").alias("net_amount_usd"),
            "currency", "channel",
            F.col("status").alias("order_status"),
            (F.col("status") == "CANCELLED").alias("is_cancelled"),
        )
    )


def agg_daily_revenue(fact: DataFrame) -> DataFrame:
    live = F.col("is_cancelled") == F.lit(False)
    return fact.groupBy("order_date", "category", "channel").agg(
        F.countDistinct(F.when(live, F.col("order_id"))).alias("orders"),
        F.sum(F.when(live, F.col("quantity")).otherwise(0)).alias("units"),
        F.coalesce(F.sum(F.when(live, F.col("net_amount_usd"))), F.lit(0)).cast("decimal(16,2)")
        .alias("net_revenue_usd"),
        F.countDistinct(F.when(~live, F.col("order_id"))).alias("cancelled_orders"),
    )


def customer_360(
    master: DataFrame,
    fact: DataFrame,
    subscriptions: DataFrame,
    quotes: DataFrame,
    sessions: DataFrame | None,
    xref: DataFrame,
    as_of: date,
) -> DataFrame:
    erp = xref.where(F.col("source_system") == "ERP").select(
        F.col("source_id").cast("long").alias("customer_id"), "master_customer_id")

    orders = fact.where(~F.col("is_cancelled")).groupBy("master_customer_id").agg(
        F.countDistinct("order_id").alias("lifetime_orders"),
        F.sum("net_amount_usd").cast("decimal(16,2)").alias("lifetime_revenue_usd"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
    )
    subs = subscriptions.where(F.col("status") == "ACTIVE").join(erp, "customer_id") \
        .groupBy("master_customer_id").agg(
            F.count(F.lit(1)).alias("active_subscriptions"),
            F.sum("mrr").cast("decimal(14,2)").alias("mrr"))
    open_quotes = quotes.where(F.col("status") == "OPEN").join(erp, "customer_id") \
        .groupBy("master_customer_id").agg(F.count(F.lit(1)).alias("open_quotes"))

    out = (master.join(orders, "master_customer_id", "left")
           .join(subs, "master_customer_id", "left")
           .join(open_quotes, "master_customer_id", "left"))
    if sessions is not None:
        recent = sessions.where(F.col("session_date") >= F.date_sub(F.lit(as_of.isoformat()), 29)) \
            .join(erp, "customer_id").groupBy("master_customer_id") \
            .agg(F.count(F.lit(1)).alias("sessions_30d"))
        out = out.join(recent, "master_customer_id", "left")
    else:
        out = out.withColumn("sessions_30d", F.lit(None).cast("long"))

    return out.select(
        "master_customer_id", "first_name", "last_name", "email", "phone", "country_code", "segment",
        "is_erp_customer",
        F.coalesce("lifetime_orders", F.lit(0)).alias("lifetime_orders"),
        F.coalesce("lifetime_revenue_usd", F.lit(0).cast("decimal(16,2)")).alias("lifetime_revenue_usd"),
        "first_order_date", "last_order_date",
        F.coalesce("active_subscriptions", F.lit(0)).alias("active_subscriptions"),
        F.coalesce("mrr", F.lit(0).cast("decimal(14,2)")).alias("mrr"),
        F.coalesce("open_quotes", F.lit(0)).alias("open_quotes"),
        F.coalesce("sessions_30d", F.lit(0)).alias("sessions_30d"),
        F.lit(as_of.isoformat()).cast("date").alias("as_of_date"),
    )
