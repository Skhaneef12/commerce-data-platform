"""Config-driven data quality engine with thresholds.

Rules live in resources/quality/<layer>.yaml:

    - table: silver.orders
      checks:
        - {type: not_null, column: order_id}                          # 100% required
        - {type: accepted_values, column: status, values: [...], threshold: 0.99, severity: warn}
        - {type: referential, column: customer_id, ref_table: silver.customers, ref_column: customer_id,
           threshold: 0.995}

Each check produces a pass ratio (0..1), compared with its threshold (default 1.0).
  severity=error  a failure blocks the pipeline (QualityGateError -> Airflow task fails)
  severity=warn   recorded and alerted on, but doesn't block

Row-level checks (not_null, accepted_values, range, regex) on one table are
computed in a single aggregation pass instead of one scan per check.
Results are appended to <lake>/quality/results for trend analysis and dashboards.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from importlib import resources
from statistics import mean
from typing import Any

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

ROW_LEVEL = {"not_null", "accepted_values", "range", "regex"}
TABLE_LEVEL = {"unique", "row_count", "referential", "freshness", "volume_anomaly"}


class QualityGateError(RuntimeError):
    pass


@dataclass(frozen=True)
class Check:
    table: str
    type: str
    column: str | None = None
    columns: list[str] = field(default_factory=list)
    values: list[Any] = field(default_factory=list)
    min: float | None = None
    max: float | None = None
    pattern: str | None = None
    ref_table: str | None = None
    ref_column: str | None = None
    max_age_hours: float | None = None
    max_deviation_pct: float | None = None
    threshold: float = 1.0
    severity: str = "error"
    name: str | None = None

    def __post_init__(self) -> None:
        if self.type not in ROW_LEVEL | TABLE_LEVEL:
            raise ValueError(f"{self.table}: unknown check type {self.type!r}")
        if self.severity not in ("error", "warn"):
            raise ValueError(f"{self.table}: severity must be error|warn")
        if not 0 <= self.threshold <= 1:
            raise ValueError(f"{self.table}: threshold must be between 0 and 1")

    @property
    def id(self) -> str:
        if self.name:
            return self.name
        target = self.column or "_".join(self.columns) or "table"
        return f"{self.type}:{target}"

    def row_condition(self) -> Column:
        """Boolean column: does this row pass? (row-level checks only; nulls pass except not_null)."""
        c = F.col(self.column)
        if self.type == "not_null":
            return c.isNotNull()
        if self.type == "accepted_values":
            return c.isNull() | c.isin(*self.values)
        if self.type == "range":
            cond = F.lit(True)
            if self.min is not None:
                cond = cond & (c >= F.lit(self.min))
            if self.max is not None:
                cond = cond & (c <= F.lit(self.max))
            return c.isNull() | cond
        if self.type == "regex":
            return c.isNull() | c.rlike(self.pattern)
        raise ValueError(self.type)


@dataclass
class CheckResult:
    run_id: str
    table: str
    check: str
    check_type: str
    severity: str
    pass_ratio: float
    threshold: float
    passed: bool
    observed: str
    checked_at: datetime


def load_checks(layer: str) -> list[Check]:
    text = resources.files("commerce_platform").joinpath(f"resources/quality/{layer}.yaml").read_text()
    out = []
    for block in yaml.safe_load(text):
        for c in block["checks"]:
            out.append(Check(table=block["table"], **c))
    return out


def volume_anomaly_ratio(today: int, history: list[int], max_deviation_pct: float) -> tuple[float, str]:
    """1.0 if today's row count is within ±max_deviation_pct of the trailing average, else 0.0.

    Without history (first runs) the check passes: there is nothing to compare against yet.
    """
    if not history:
        return 1.0, f"today={today}, no history"
    avg = mean(history)
    if avg == 0:
        return (1.0 if today == 0 else 0.0), f"today={today}, avg=0"
    deviation = abs(today - avg) / avg * 100
    return (1.0 if deviation <= max_deviation_pct else 0.0), f"today={today}, avg={avg:.0f}, dev={deviation:.1f}%"


class QualityEngine:
    def __init__(self, spark, table_resolver, run_id: str, history: DataFrame | None = None):
        self.spark = spark
        self.resolve = table_resolver  # "silver.orders" -> DataFrame
        self.run_id = run_id
        self.history = history  # previous results, used by volume_anomaly

    def _result(self, chk: Check, ratio: float, observed: str) -> CheckResult:
        return CheckResult(self.run_id, chk.table, chk.id, chk.type, chk.severity, round(ratio, 6),
                           chk.threshold, ratio >= chk.threshold, observed, datetime.now(timezone.utc))

    def _row_level(self, df: DataFrame, checks: list[Check], total: int) -> list[CheckResult]:
        if not checks:
            return []
        aggs = [F.sum(F.when(c.row_condition(), 1).otherwise(0)).alias(f"c{i}") for i, c in enumerate(checks)]
        row = df.agg(*aggs).first()
        out = []
        for i, c in enumerate(checks):
            ok = row[f"c{i}"] or 0
            ratio = ok / total if total else 1.0
            out.append(self._result(c, ratio, f"{total - ok} of {total} rows failed"))
        return out

    def _table_level(self, df: DataFrame, c: Check, total: int) -> CheckResult:
        if c.type == "unique":
            cols = c.columns or [c.column]
            distinct = df.select(*cols).distinct().count()
            ratio = distinct / total if total else 1.0
            return self._result(c, ratio, f"{total - distinct} duplicate rows on {cols}")
        if c.type == "row_count":
            ok = (c.min is None or total >= c.min) and (c.max is None or total <= c.max)
            return self._result(c, 1.0 if ok else 0.0, f"rows={total}")
        if c.type == "referential":
            ref = self.resolve(c.ref_table).select(F.col(c.ref_column).alias("_ref")).distinct()
            keys = df.where(F.col(c.column).isNotNull()).select(F.col(c.column).alias("_ref"))
            n = keys.count()
            orphans = keys.join(ref, "_ref", "left_anti").count()
            ratio = (n - orphans) / n if n else 1.0
            return self._result(c, ratio, f"{orphans} of {n} {c.column} values missing in {c.ref_table}")
        if c.type == "freshness":
            latest = df.agg(F.max(c.column).alias("m")).first()["m"]
            if latest is None:
                return self._result(c, 0.0, "no rows")
            if latest.tzinfo is None:
                latest = latest.replace(tzinfo=timezone.utc)
            age_h = (datetime.now(timezone.utc) - latest).total_seconds() / 3600
            return self._result(c, 1.0 if age_h <= c.max_age_hours else 0.0,
                                f"newest={latest.isoformat()}, age={age_h:.1f}h")
        if c.type == "volume_anomaly":
            ratio, observed = volume_anomaly_ratio(total, self._recent_counts(c.table),
                                                   c.max_deviation_pct or 50)
            return self._result(c, ratio, observed)
        raise ValueError(c.type)

    def _recent_counts(self, table: str, n: int = 7) -> list[int]:
        """Row counts from the last n runs (row_count_snapshot results)."""
        if self.history is None:
            return []
        rows = (
            self.history.where((F.col("table") == table) & (F.col("check_type") == "row_count_snapshot"))
            .orderBy(F.col("checked_at").desc())
            .limit(n)
            .select(F.regexp_extract("observed", r"rows=(\d+)", 1).alias("rows"))
            .collect()
        )
        return [int(r["rows"]) for r in rows if r["rows"]]

    def run(self, checks: list[Check]) -> list[CheckResult]:
        results: list[CheckResult] = []
        by_table: dict[str, list[Check]] = {}
        for c in checks:
            by_table.setdefault(c.table, []).append(c)
        for table, cs in by_table.items():
            df = self.resolve(table).cache()
            total = df.count()
            results += self._row_level(df, [c for c in cs if c.type in ROW_LEVEL], total)
            results += [self._table_level(df, c, total) for c in cs if c.type in TABLE_LEVEL]
            # Snapshot of the row count, used as history by future volume_anomaly checks.
            results.append(CheckResult(self.run_id, table, "row_count_snapshot", "row_count_snapshot", "info",
                                       1.0, 0.0, True, f"rows={total}", datetime.now(timezone.utc)))
            df.unpersist()
        return results

    @staticmethod
    def failures(results: list[CheckResult], severity: str = "error") -> list[CheckResult]:
        return [r for r in results if not r.passed and r.severity == severity]

    def to_df(self, results: list[CheckResult]) -> DataFrame:
        return self.spark.createDataFrame([asdict(r) for r in results])
