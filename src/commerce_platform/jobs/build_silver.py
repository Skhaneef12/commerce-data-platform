"""Bronze -> silver for every mapped table (metadata-driven).

    commerce-job build_silver --env dev --date 2026-10-12 [--tables orders] [--full]

For each mapping in resources/mappings/:
  1. read bronze partitions with _ingest_date >= --date (partition pruning: the
     rest of the history isn't scanned). --full reprocesses all of bronze.
  2. apply the mapping (rename, cast, cleanse)
  3. rows missing required fields -> quarantine/silver_<table>
  4. MERGE into silver by business key; the newest `sequence_by` wins

Idempotent: re-running a date, or overlapping dates, gives the same silver.
"""
from __future__ import annotations

from pyspark.sql import functions as F

from commerce_platform.io.delta import merge_upsert, read_delta, table_exists
from commerce_platform.jobs.base import job_context
from commerce_platform.mapping import apply_mapping, load_mappings, split_required


def main(argv=None) -> None:
    extra = [
        (("--tables",), {"default": "", "help": "comma-separated mapping names; default all"}),
        (("--full",), {"action": "store_true", "help": "reprocess all bronze partitions"}),
    ]
    with job_context("build_silver", argv, extra, with_connectors=False) as ctx:
        wanted = {t.strip() for t in ctx.args.tables.split(",") if t.strip()}
        for name, m in load_mappings().items():
            if wanted and name not in wanted:
                continue
            src = ctx.table(m.source)
            if not table_exists(ctx.spark, src):
                ctx.log.warning("bronze table missing, skipping", extra={"table": m.source})
                continue
            bronze = read_delta(ctx.spark, src)
            if not ctx.args.full:
                bronze = bronze.where(F.col("_ingest_date") >= F.lit(ctx.run_date.isoformat()))

            mapped = apply_mapping(bronze, m).cache()
            good, bad = split_required(mapped, m)
            n_bad = bad.count()
            if n_bad:
                bad.withColumn("_quarantined_at", F.current_timestamp()).write.format("delta") \
                    .mode("append").save(ctx.table(f"quarantine.silver_{name}"))
                ctx.log.warning("rows quarantined", extra={"table": m.target, "rows": n_bad})

            n_good = good.count()
            merge_upsert(ctx.spark, good, ctx.table(m.target), keys=m.keys, sequence_col=m.sequence_by,
                         partition_by=m.partition_by)
            mapped.unpersist()
            ctx.record_rows(m.target, n_good)


if __name__ == "__main__":
    main()
