# ADR 0002: Config-driven quality engine with thresholds

**Status:** accepted

## Context
We need blocking gates (never publish bad data), softer warnings, thresholds ("99.9% of orders reference a
known customer"), volume anomaly detection, and results stored for trends and alerts. Rules must be
reviewable by non-engineers.

## Options
1. Great Expectations: powerful, but heavy configuration and a large dependency for our needs.
2. Deequ / PyDeequ: excellent on Scala/Spark; the PySpark wrapper lags Spark releases.
3. **Small in-house engine driven by YAML.**

## Decision
Option 3 (`quality/engine.py` + `resources/quality/*.yaml`):
* 9 check types: not_null, unique, accepted_values, range, regex, referential, row_count, freshness, volume_anomaly
* every check has a `threshold` (pass ratio) and a `severity` (error blocks, warn alerts)
* row-level checks on a table are computed in **one aggregation pass**
* results are appended to a Delta table and pushed to Prometheus

## Consequences
* About 200 lines we own and test (`tests/spark/test_gold_quality.py`), with no dependency to upgrade.
* Can move to Deequ/GX later: the YAML rules map one-to-one to their constraint types.
