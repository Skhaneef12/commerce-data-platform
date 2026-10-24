"""Customer MDM: silver ERP customers + CRM contacts -> golden records + crosswalk.

    commerce-job build_mdm --env dev

Outputs
  silver.customer_master   one golden record per real customer
  silver.customer_xref     source_system + source_id -> master_customer_id

Recomputed in full each run: matching is transitive, so one new record can merge
two existing clusters, and a full recompute keeps that simple and correct.
"""
from __future__ import annotations

from pyspark.sql import functions as F

from commerce_platform.io.delta import read_delta
from commerce_platform.jobs.base import job_context
from commerce_platform.transforms.mdm import run_mdm


def main(argv=None) -> None:
    with job_context("build_mdm", argv, with_connectors=False) as ctx:
        erp = read_delta(ctx.spark, ctx.table("silver.customers"))
        crm = read_delta(ctx.spark, ctx.table("silver.crm_customers"))
        master, xref = run_mdm(erp, crm)

        master.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
            .save(ctx.table("silver.customer_master"))
        xref.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
            .save(ctx.table("silver.customer_xref"))

        stats = read_delta(ctx.spark, ctx.table("silver.customer_master")).agg(
            F.count(F.lit(1)).alias("golden"),
            F.sum(F.when(F.col("source_record_count") > 1, 1).otherwise(0)).alias("merged"),
        ).first()
        sources = erp.count() + crm.count()
        ctx.record_rows("silver.customer_master", stats["golden"])
        ctx.log.info("mdm summary", extra={
            "source_records": sources, "golden_records": stats["golden"],
            "clusters_with_multiple_sources": stats["merged"],
            "duplicate_reduction_pct": round(100 * (1 - stats["golden"] / max(sources, 1)), 1),
        })


if __name__ == "__main__":
    main()
