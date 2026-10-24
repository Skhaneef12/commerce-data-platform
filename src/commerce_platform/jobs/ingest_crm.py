"""CRM CSV drops -> bronze, each file exactly once (Auto Loader-style).

    commerce-job ingest_crm --env dev

A file-source stream with trigger(availableNow=True) processes every file not
yet seen (tracked in the checkpoint), then stops. It behaves like a batch job
that never re-reads or misses a file, and is the open-source equivalent of
Databricks Auto Loader.

Bad rows (unparseable, or missing required fields) go to quarantine with the
reason and source file; they don't stop the load.
"""
from __future__ import annotations

import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from commerce_platform.jobs.base import job_context
from commerce_platform.sources import CRM_LANDING_DIR

CRM_SCHEMA = StructType([
    StructField("crm_id", StringType()),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("email", StringType()),
    StructField("phone", StringType()),
    StructField("country", StringType()),
    StructField("lead_source", StringType()),
    StructField("last_modified", TimestampType()),
    StructField("_corrupt_record", StringType()),
])

REQUIRED = ("crm_id", "last_modified")


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(valid rows, quarantined rows with a reason column)."""
    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("unparseable"))
        .otherwise(F.concat_ws(",", *[F.when(F.col(c).isNull(), F.lit(f"missing_{c}")) for c in REQUIRED]))
    )
    tagged = df.withColumn("_reject_reason", reason)
    bad = tagged.where(F.col("_reject_reason") != "")
    good = tagged.where(F.col("_reject_reason") == "").drop("_reject_reason", "_corrupt_record")
    return good, bad


def main(argv=None) -> None:
    with job_context("ingest_crm", argv, with_connectors=False) as ctx:
        landing = f"{ctx.cfg.lake.landing}/{CRM_LANDING_DIR}"
        if "://" not in landing:  # local lake: the stream needs the folder to exist
            os.makedirs(landing, exist_ok=True)
        bronze, quarantine = ctx.table("bronze.crm_customers"), ctx.table("quarantine.crm_customers")
        counts = {"good": 0, "bad": 0}

        def process(batch: DataFrame, batch_id: int) -> None:
            # Spark needs the batch cached before it can filter on _corrupt_record.
            batch = batch.cache()
            good, bad = split_valid(batch)
            meta = {"_batch_id": F.lit(ctx.run_id), "_ingested_at": F.current_timestamp(),
                    "_ingest_date": F.current_date()}
            # txnAppId/txnVersion make the append idempotent if Spark retries this batch.
            (good.withColumns(meta).write.format("delta").mode("append").partitionBy("_ingest_date")
             .option("txnAppId", "ingest_crm_bronze").option("txnVersion", batch_id).save(bronze))
            (bad.withColumns(meta).write.format("delta").mode("append")
             .option("txnAppId", "ingest_crm_quarantine").option("txnVersion", batch_id).save(quarantine))
            counts["good"] += good.count()
            counts["bad"] += bad.count()
            batch.unpersist()

        query = (
            ctx.spark.readStream.schema(CRM_SCHEMA)
            .option("header", True)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .csv(landing)
            .withColumn("_source_file", F.col("_metadata.file_path"))  # lineage: which drop it came from
            .writeStream.foreachBatch(process)
            .option("checkpointLocation", f"{ctx.cfg.lake.checkpoints}/ingest_crm")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        ctx.record_rows("bronze.crm_customers", counts["good"])
        ctx.record_rows("quarantine.crm_customers", counts["bad"])


if __name__ == "__main__":
    main()
