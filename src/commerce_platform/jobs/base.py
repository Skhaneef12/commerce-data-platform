"""Common job runtime: config, SparkSession, JSON logger, metrics, timing.

Every job follows the same shape, so logs and metrics look identical across the
platform:

    def main(argv=None):
        with job_context("build_silver", argv) as ctx:
            ...  # ctx.spark, ctx.cfg, ctx.log, ctx.metrics, ctx.run_date
"""
from __future__ import annotations

import argparse
import os
import time
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession

from commerce_platform.config import Config, load_config
from commerce_platform.log import get_logger
from commerce_platform.metrics import JobMetrics


@dataclass
class JobContext:
    name: str
    cfg: Config
    spark: SparkSession
    log: object
    metrics: JobMetrics
    run_id: str
    run_date: date
    args: argparse.Namespace

    def table(self, name: str) -> str:
        return self.cfg.lake.table(name)

    def record_rows(self, table: str, rows: int) -> None:
        self.metrics.rows.labels(job=self.name, table=table).set(rows)
        self.log.info("rows written", extra={"table": table, "rows": rows})


def parse_args(argv: Sequence[str] | None, extra: Sequence[tuple] = ()) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--env", default=None, help="dev | docker | staging | prod (default $COMMERCE_ENV)")
    p.add_argument(
        "--date",
        default=(datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat(),
        help="logical date (yyyy-mm-dd) to process; defaults to yesterday UTC",
    )
    for flags, kwargs in extra:
        p.add_argument(*flags, **kwargs)
    return p.parse_args(argv)


@contextmanager
def job_context(
    name: str,
    argv: Sequence[str] | None = None,
    extra_args: Sequence[tuple] = (),
    with_connectors: bool = True,
) -> Iterator[JobContext]:
    from commerce_platform.spark import get_spark

    # Python-side datetimes (collected rows, watermarks) must be UTC like the Spark session.
    os.environ["TZ"] = "UTC"
    time.tzset()
    args = parse_args(argv, extra_args)
    cfg = load_config(args.env)
    run_id = uuid.uuid4().hex[:12]
    log = get_logger(f"commerce.{name}", env=cfg.env, job=name, run_id=run_id)
    metrics = JobMetrics(job=name, enabled=cfg.metrics.enabled, pushgateway=cfg.metrics.pushgateway)
    spark = get_spark(f"commerce-{name}", cfg, with_connectors=with_connectors)
    ctx = JobContext(name, cfg, spark, log, metrics, run_id, date.fromisoformat(args.date), args)

    start = time.time()
    log.info("job started", extra={"run_date": args.date})
    try:
        yield ctx
    except Exception:
        metrics.failures.labels(job=name).inc()
        log.exception("job failed")
        raise
    else:
        metrics.last_success.labels(job=name).set(time.time())
        log.info("job succeeded", extra={"seconds": round(time.time() - start, 1)})
    finally:
        metrics.duration.labels(job=name).set(time.time() - start)
        metrics.push()
