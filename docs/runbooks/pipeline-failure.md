# Runbook: pipeline job failed

**Alerts:** `PipelineJobFailed`, `GoldTableStale`, Airflow failure callback, Databricks failure email.

## 1. Triage (5 min)
1. Open the failed task log (Airflow UI → task → Log, or the `log_url` in the alert).
2. Copy the `run_id` from any log line and pull everything that run logged:
   * Splunk: `index=commerce run_id="<run_id>" | sort _time`
   * Docker: `docker compose logs airflow | grep <run_id>`
3. Classify it:

| Symptom in log | Likely cause | Go to |
|---|---|---|
| `QualityGateError` | bad data | [data-quality-failure.md](data-quality-failure.md) |
| `ORA-`, `Connection refused`, JDBC timeout | source unavailable | §2 |
| `ConcurrentAppendException` / `ConcurrentModificationException` | two writers on one Delta table | §3 |
| `OutOfMemoryError`, executor lost, spill | data volume or skew | §4 |
| `AnalysisException: cannot resolve` | schema change upstream | §5 |

## 2. Source unavailable
* Check the source (Oracle: `docker compose ps oracle`; Azure: self-hosted IR status in ADF).
* Nothing is lost: the watermark only moves after a successful bronze write. When the source is back,
  **clear the task in Airflow**; it picks up the same window.

## 3. Concurrent writes
* `max_active_runs=1` should prevent this. Look for a manual run or a backfill overlapping the schedule.
* Wait for the other run, then clear the task. MERGE / replaceWhere are idempotent.

## 4. Memory / skew
* Spark UI → Stages: one task far slower than the median means skew. Confirm AQE skew join is on.
  Otherwise see salting in [spark-optimization.md](../spark-optimization.md).
* Spill to disk: increase `spark.shuffle_partitions` for the env, or the worker size in the bundle.

## 5. Upstream schema change
* New column: harmless (mapping selects explicit columns). Add it to the mapping YAML if needed.
* Renamed or removed column: update `resources/mappings/<table>.yaml`, run `make docs` and the tests,
  deploy, then re-run.

## 6. Recover
* Re-run is always safe: `airflow tasks clear commerce_daily -t <task> -s <ds> -e <ds>`.
* Missed several days: `airflow dags backfill -s <from> -e <to> commerce_daily`.
* Close the incident with: cause, impact window, fix, follow-up (test, alert or check that would have caught it sooner).
