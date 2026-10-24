"""Single entry point for every job.

    commerce-job <job> [--env dev] [--date 2026-10-12] [job-specific flags]
    python -m commerce_platform.run build_silver --env docker --date 2026-10-12

Airflow, Docker and the Databricks wheel task all call this, so a job runs
the same way everywhere.
"""
from __future__ import annotations

import importlib
import sys

JOBS = {
    # data generators (sources)
    "seed_oracle": "commerce_platform.generators.oracle_seed",
    "export_crm": "commerce_platform.generators.crm_export",
    "produce_events": "commerce_platform.generators.event_producer",
    # bronze
    "ingest_oracle": "commerce_platform.jobs.ingest_oracle",
    "ingest_crm": "commerce_platform.jobs.ingest_crm",
    "stream_events": "commerce_platform.jobs.stream_events",
    # silver / gold
    "build_silver": "commerce_platform.jobs.build_silver",
    "build_mdm": "commerce_platform.jobs.build_mdm",
    "build_gold": "commerce_platform.jobs.build_gold",
    "publish_mongo": "commerce_platform.jobs.publish_mongo",
    # quality, reliability, maintenance
    "run_quality": "commerce_platform.jobs.run_quality",
    "check_slos": "commerce_platform.jobs.check_slos",
    "optimize_tables": "commerce_platform.jobs.optimize_tables",
    "benchmark": "commerce_platform.jobs.benchmark",
}


def main(argv: list[str] | None = None) -> None:
    argv = sys.argv[1:] if argv is None else argv
    if not argv or argv[0] not in JOBS:
        names = "\n  ".join(sorted(JOBS))
        sys.exit(f"usage: commerce-job <job> [options]\n\njobs:\n  {names}")
    module = importlib.import_module(JOBS[argv[0]])
    module.main(argv[1:])


if __name__ == "__main__":
    main()
