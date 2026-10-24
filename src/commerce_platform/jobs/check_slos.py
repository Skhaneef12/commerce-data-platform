"""Measure SLIs and enforce SLOs (see docs/slos.md).

    commerce-job check_slos --env dev [--scope streaming|batch|all]

  streaming  freshness of silver.customer_sessions and silver.order_status
             SLO: newest record <= streaming_freshness_minutes old
  batch      gold.fact_order_lines contains yesterday       (gold freshness)
             yesterday's order volume >= min_daily_orders   (volume / completeness)

Every SLI is pushed to Prometheus, where alert rules fire on breaches
(observability/prometheus/rules/slo_alerts.yml). The job also exits non-zero on
a breach, so the Airflow task fails and pages on-call.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import functions as F

from commerce_platform.io.delta import read_delta, table_exists
from commerce_platform.jobs.base import JobContext, job_context


@dataclass
class Sli:
    name: str
    value: float
    objective: float
    ok: bool
    unit: str


def lag_minutes(latest: datetime | None, now: datetime) -> float | None:
    if latest is None:
        return None
    if latest.tzinfo is None:
        latest = latest.replace(tzinfo=timezone.utc)
    return (now - latest).total_seconds() / 60


def streaming_slis(ctx: JobContext, now: datetime) -> list[Sli]:
    out = []
    limit = ctx.cfg.slo.streaming_freshness_minutes
    for table, col in (("silver.customer_sessions", "session_end"), ("silver.order_status", "status_ts")):
        path = ctx.table(table)
        latest = read_delta(ctx.spark, path).agg(F.max(col)).first()[0] if table_exists(ctx.spark, path) else None
        lag = lag_minutes(latest, now)
        value = lag if lag is not None else float("inf")
        if lag is not None:
            ctx.metrics.freshness.labels(table=table).set(lag)
        out.append(Sli(f"freshness:{table}", value, limit, value <= limit, "minutes"))
    return out


def batch_slis(ctx: JobContext) -> list[Sli]:
    yesterday = ctx.run_date  # --date defaults to yesterday (UTC)
    path = ctx.table("gold.fact_order_lines")
    if not table_exists(ctx.spark, path):
        return [Sli("gold_has_yesterday", 0, 1, False, "bool")]
    day = read_delta(ctx.spark, path).where(F.col("order_date") == F.lit(yesterday.isoformat()))
    orders = day.select("order_id").distinct().count()
    return [
        Sli("gold_has_yesterday", 1 if orders else 0, 1, orders > 0, "bool"),
        Sli("daily_order_volume", orders, ctx.cfg.slo.min_daily_orders,
            orders >= ctx.cfg.slo.min_daily_orders, "orders"),
    ]


def main(argv=None) -> None:
    extra = [(("--scope",), {"choices": ["streaming", "batch", "all"], "default": "all"})]
    with job_context("check_slos", argv, extra, with_connectors=False) as ctx:
        now = datetime.now(timezone.utc)
        slis: list[Sli] = []
        if ctx.args.scope in ("streaming", "all"):
            slis += streaming_slis(ctx, now)
        if ctx.args.scope in ("batch", "all"):
            slis += batch_slis(ctx)
        for s in slis:
            (ctx.log.info if s.ok else ctx.log.error)("sli", extra={
                "sli": s.name, "value": round(s.value, 2), "objective": s.objective, "ok": s.ok, "unit": s.unit})
        breaches = [s.name for s in slis if not s.ok]
        if breaches:
            raise RuntimeError(f"SLO breach: {', '.join(breaches)} (runbook: docs/runbooks/slo-breach.md)")


if __name__ == "__main__":
    main()
