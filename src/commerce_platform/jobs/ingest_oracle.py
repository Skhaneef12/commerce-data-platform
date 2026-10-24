"""Oracle ERP -> bronze (incremental, append-only).

    commerce-job ingest_oracle --env dev [--tables orders,order_lines] [--full]

ingest_mode = jdbc     read Oracle directly with watermarks (local / Docker)
ingest_mode = landing  read the Parquet files Azure Data Factory copied into
                       landing/oracle/<table>/<date>/ (ADF owns the watermark there)

Bronze keeps every extracted version of every row (append-only, partitioned by
_ingest_date), so silver can always be rebuilt from it.
"""
from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from commerce_platform.io.jdbc import incremental_query, read_oracle, upper_bound
from commerce_platform.io.state import get_watermark, set_watermark
from commerce_platform.jobs.base import JobContext, job_context
from commerce_platform.sources import ORACLE_TABLES, OracleTable


def add_ingest_metadata(df: DataFrame, source: str, run_id: str) -> DataFrame:
    return (
        df.withColumn("_source", F.lit(source))
        .withColumn("_batch_id", F.lit(run_id))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingest_date", F.current_date())
    )


def extract_jdbc(ctx: JobContext, table: OracleTable, full: bool) -> tuple[DataFrame, datetime]:
    since = None if full else get_watermark(ctx.spark, ctx.cfg.lake.state, "oracle", table.name)
    until = upper_bound(datetime.now(timezone.utc).replace(tzinfo=None))
    query = incremental_query(ctx.cfg.oracle.schema, table.name, table.watermark_col, since, until)
    ctx.log.info("extracting", extra={"table": table.name, "since": str(since), "until": str(until)})
    df = read_oracle(ctx.spark, ctx.cfg.oracle, query,
                     partition_col=table.primary_key if table.parallel_read else None)
    return df, until


def extract_landing(ctx: JobContext, table: OracleTable) -> DataFrame:
    path = f"{ctx.cfg.lake.landing}/oracle/{table.name}/{ctx.run_date.isoformat()}"
    return ctx.spark.read.parquet(path)


def main(argv=None) -> None:
    extra = [
        (("--tables",), {"default": "", "help": "comma-separated subset; default all"}),
        (("--full",), {"action": "store_true", "help": "ignore watermarks, extract everything"}),
    ]
    with job_context("ingest_oracle", argv, extra) as ctx:
        wanted = {t.strip() for t in ctx.args.tables.split(",") if t.strip()}
        for table in [t for t in ORACLE_TABLES if not wanted or t.name in wanted]:
            if ctx.cfg.oracle.ingest_mode == "landing":
                df, new_wm = extract_landing(ctx, table), None
            else:
                df, new_wm = extract_jdbc(ctx, table, ctx.args.full)

            out = add_ingest_metadata(df, f"oracle.{table.name}", ctx.run_id).cache()
            rows = out.count()
            if rows:
                (out.write.format("delta").mode("append").partitionBy("_ingest_date")
                 .save(ctx.table(f"bronze.oracle_{table.name}")))
            out.unpersist()
            ctx.record_rows(f"bronze.oracle_{table.name}", rows)

            # Move the watermark only after the data is safely in bronze.
            if new_wm is not None:
                set_watermark(ctx.spark, ctx.cfg.lake.state, "oracle", table.name, new_wm, ctx.run_id)


if __name__ == "__main__":
    main()
