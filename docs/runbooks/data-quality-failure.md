# Runbook: data quality gate failed

**Alerts:** `DataQualityGateFailed` (page), `DataQualityWarning` (ticket).

The gate failed *before* publishing, so consumers still see yesterday's good data. The priority is
correctness, not speed.

## 1. Which check, how bad?
```sql
-- Spark SQL / Databricks
SELECT checked_at, table, check, severity, pass_ratio, threshold, observed
FROM delta.`<lake>/quality/results`
WHERE run_id = '<run_id>' AND NOT passed
```
Compare `pass_ratio` with recent runs: a sudden drop points to an upstream incident; a slow drift
points to a business change.

## 2. Common cases

| Check | Typical cause | Action |
|---|---|---|
| `unique:order_id` | MERGE source not deduplicated, or a bad backfill | Inspect duplicates; re-run `build_silver` (MERGE dedups by sequence column) |
| `referential:customer_id` | orders arrived before their customer (extraction order) | Usually self-heals next hourly run; re-run silver after `ingest_oracle` |
| `accepted_values:status` | new status value in the ERP | Confirm with the business; add it to `silver.yaml` + mapping; deploy |
| `range:*` | data entry error upstream | Quarantine or fix at source; never "fix" silently in the pipeline |
| `volume_anomaly` | holiday, outage upstream, or duplicated load | Check the source counts before acting |
| `fact_customer_resolved` | MDM didn't map a source customer | Check `silver.customer_xref` for the id; re-run `build_mdm` |

## 3. Decide
* **Real data problem:** fix at the source or quarantine, re-run from silver.
* **Rule is wrong (business changed):** change the YAML in a PR (reviewed like code), deploy, re-run.
* **Must publish anyway** (rare, needs data owner approval): re-run with the check temporarily set to
  `severity: warn` in a hotfix PR. Never skip the gate by editing tables by hand.

## 4. After
Add a test or a tighter check if this could have been caught earlier (e.g. at bronze/silver instead of gold).
