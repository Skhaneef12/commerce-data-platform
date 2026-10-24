"""Weekly Delta maintenance: compaction, Z-ordering, vacuum.

    commerce-job optimize_tables --env dev [--vacuum-hours 168]

* OPTIMIZE (bin-packing) merges the many small files that streaming and
  frequent MERGEs create into ~1 GB files: fewer files to open, faster scans.
* ZORDER BY co-locates rows with similar values (e.g. master_customer_id), so
  data skipping prunes more files for customer lookups.
* VACUUM deletes files no longer referenced, after the retention window that
  time travel and running readers need (7 days by default).
"""
from __future__ import annotations

from commerce_platform.io.delta import table_exists
from commerce_platform.jobs.base import job_context

ZORDER = {
    "gold.fact_order_lines": ["master_customer_id"],
    "silver.orders": ["customer_id"],
    "silver.customer_sessions": ["customer_id"],
}
COMPACT_ONLY = ["bronze.kafka_events", "silver.order_status", "silver.order_lines", "gold.agg_daily_revenue",
                "quality.results"]


def main(argv=None) -> None:
    extra = [(("--vacuum-hours",), {"type": int, "default": 168})]
    with job_context("optimize_tables", argv, extra, with_connectors=False) as ctx:
        from delta.tables import DeltaTable

        for name in [*ZORDER, *COMPACT_ONLY]:
            path = ctx.table(name)
            if not table_exists(ctx.spark, path):
                continue
            dt = DeltaTable.forPath(ctx.spark, path)
            opt = dt.optimize()
            metrics = opt.executeZOrderBy(*ZORDER[name]) if name in ZORDER else opt.executeCompaction()
            m = metrics.select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
            dt.vacuum(ctx.args.vacuum_hours)
            ctx.log.info("optimized", extra={"table": name, "files_added": m[0], "files_removed": m[1],
                                             "zorder": ZORDER.get(name, [])})


if __name__ == "__main__":
    main()
