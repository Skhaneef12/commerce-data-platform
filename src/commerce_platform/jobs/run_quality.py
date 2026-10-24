"""Quality gate for a layer.

    commerce-job run_quality --env dev --layer silver

Runs every check in resources/quality/<layer>.yaml, stores the results in
<lake>/quality/results, pushes them to Prometheus, and exits non-zero if any
error-severity check fails. The Airflow task then goes red, and downstream
tasks don't publish bad data.
"""
from __future__ import annotations

from commerce_platform.io.delta import read_delta, table_exists
from commerce_platform.jobs.base import job_context
from commerce_platform.quality.engine import QualityEngine, QualityGateError, load_checks


def main(argv=None) -> None:
    extra = [(("--layer",), {"choices": ["silver", "gold"], "required": True})]
    with job_context("run_quality", argv, extra, with_connectors=False) as ctx:
        results_path = f"{ctx.cfg.lake.quality}/results"
        history = read_delta(ctx.spark, results_path) if table_exists(ctx.spark, results_path) else None
        engine = QualityEngine(ctx.spark, lambda t: read_delta(ctx.spark, ctx.table(t)), ctx.run_id, history)

        results = engine.run(load_checks(ctx.args.layer))
        engine.to_df(results).write.format("delta").mode("append").save(results_path)

        for r in results:
            if r.check_type == "row_count_snapshot":
                continue
            ctx.metrics.dq_passed.labels(table=r.table, check=r.check, severity=r.severity).set(int(r.passed))
            ctx.metrics.dq_ratio.labels(table=r.table, check=r.check).set(r.pass_ratio)
            level = ctx.log.info if r.passed else (ctx.log.error if r.severity == "error" else ctx.log.warning)
            level("dq check", extra={"table": r.table, "check": r.check, "passed": r.passed,
                                     "pass_ratio": r.pass_ratio, "threshold": r.threshold,
                                     "observed": r.observed, "severity": r.severity})

        errors = QualityEngine.failures(results, "error")
        warns = QualityEngine.failures(results, "warn")
        ctx.log.info("dq summary", extra={"checks": len(results), "errors": len(errors), "warnings": len(warns)})
        if errors:
            raise QualityGateError(
                f"{len(errors)} blocking check(s) failed: " + "; ".join(f"{e.table} {e.check}" for e in errors))


if __name__ == "__main__":
    main()
