# Runbook: freshness SLO breach

**Alerts:** `StreamingFreshnessSLOBreach`, `commerce_slo_monitor` task failure.

## 1. Is data flowing in?
* Grafana → *Streaming*: input rows/second. Zero means a producer or Kafka problem, not Spark.
  * `docker compose logs kafka` / Event Hubs metrics in Azure (incoming messages).
* Kafka offsets behind latest growing means Spark is too slow → [streaming-lag.md](streaming-lag.md).

## 2. Is the streaming job alive?
* Local: `docker compose ps streaming`, `docker compose logs --tail 200 streaming`.
* Azure: Databricks → Workflows → `commerce-streaming` (continuous jobs restart automatically; check the restart count).
* Look for `StreamingQueryException`. Corrupt checkpoint after a code change → see §3.

## 3. Restarting safely
* A restart resumes from the checkpoint: no loss, no duplicates (Delta sink + idempotent MERGE).
* **Changing the streaming query** (new aggregation, different watermark) may make the old checkpoint
  incompatible. Deploy with a new checkpoint path and replay from bronze (it holds raw events).
  Never delete a checkpoint in place without a plan.

## 4. Remember the floor
Session freshness can't be below gap + watermark (~40 min). If lag sits around 45 min with no growth,
the system is healthy; check the SLO threshold before escalating.
