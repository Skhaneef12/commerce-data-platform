"""Publish gold.customer_360 to MongoDB (serving layer for APIs and apps).

    commerce-job publish_mongo --env dev

Upserts one document per master_customer_id (replace by _id), so re-runs are
idempotent and readers never see a half-empty collection. A plain overwrite
would drop the collection first.
"""
from __future__ import annotations

from pyspark.sql import functions as F

from commerce_platform.io.delta import read_delta
from commerce_platform.jobs.base import job_context


def main(argv=None) -> None:
    with job_context("publish_mongo", argv) as ctx:
        if not ctx.cfg.mongo.enabled:
            ctx.log.info("mongo publishing disabled for this env")
            return
        docs = (
            read_delta(ctx.spark, ctx.table("gold.customer_360"))
            .withColumn("_id", F.col("master_customer_id"))
            # Mongo has no decimal(16,2) mapping that every client reads well; store doubles.
            .withColumn("lifetime_revenue_usd", F.col("lifetime_revenue_usd").cast("double"))
            .withColumn("mrr", F.col("mrr").cast("double"))
            .withColumn("published_at", F.current_timestamp())
        )
        (docs.write.format("mongodb").mode("append")
         .option("connection.uri", ctx.cfg.mongo.uri)
         .option("database", ctx.cfg.mongo.database)
         .option("collection", "customer_360")
         .option("operationType", "replace")
         .option("idFieldList", "_id")
         .option("upsertDocument", "true")
         .save())
        ctx.record_rows("mongo.customer_360", docs.count())


if __name__ == "__main__":
    main()
