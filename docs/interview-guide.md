# Interview Guide: talking through this project

Short answers you can give in an interview, each pointing at the code that proves it. Read the code
behind every answer before you use it.

## The 60-second overview
> "It's a commerce data platform modeled on the kind of system I support at Cisco: orders, quotes,
> subscriptions, products, pricing and customer master data. Ten sources: seven Oracle ERP tables
> extracted incrementally, a CRM file feed, and two Kafka streams. PySpark and Delta Lake in a medallion
> layout. Silver is metadata-driven from YAML mappings. An MDM step matches ERP and CRM customers into
> golden records, which feed an SCD2 customer dimension and a star schema. Every layer has a
> config-driven quality gate with thresholds. Airflow orchestrates it locally; on Azure, ADF extracts
> from Oracle and Databricks Workflows run the same code from a wheel. Prometheus and Grafana track
> freshness SLOs, quality and job health, with runbooks for each alert."

## Likely questions

**1. How does incremental extraction avoid missing or duplicating rows?**
Watermark on `UPDATED_AT` with a window `(last, upper]`. The upper bound is *now minus 2 minutes*, so
rows from transactions that commit late aren't skipped. The new watermark is saved only after the
bronze write succeeds, so a failed run retries the same window. Duplicates across windows are harmless
because silver MERGEs by key with a sequence guard. → `io/jdbc.py`, `jobs/ingest_oracle.py`, `io/state.py`

**2. How do you make jobs idempotent?**
Silver: `MERGE ... WHEN MATCHED AND s.updated_at > t.updated_at`, and the source is deduplicated first.
Gold: `replaceWhere` on the dates rebuilt. Streaming: checkpoints plus a transactional Delta sink, and
the foreachBatch MERGE is idempotent. CRM foreachBatch uses `txnAppId/txnVersion`. Mongo: upsert by
`_id`. The end-to-end test re-runs everything and asserts identical totals.
→ `io/delta.py`, `tests/delta/test_pipeline_end_to_end.py`

**3. Explain your SCD2 implementation.**
One MERGE. Changed keys appear twice in the source: once with the real key (closes the current row)
and once with a NULL merge key (inserts the new version). A `row_hash` over the tracked columns means
unchanged rows are skipped. The first version is back-dated so old orders still find a version, and
the fact uses a point-in-time join. → `scd2_merge`, `customer_scd2_input`, `fact_order_lines`

**4. How does MDM matching work, and why not just match on email?**
About 15% of CRM records have no email. Phone + last name catches those; phone alone would merge
colleagues who share an office line (there's a test for that). Matching is transitive via label
propagation. Survivorship: the ERP wins for names and segment, the most recent record wins for contact
details. Master ids are stable. → `transforms/mdm.py`, `tests/spark/test_mdm.py`

**5. Late and duplicate events in streaming?**
Watermark of 10 minutes on event time. Sessions use `session_window`; dedup uses
`dropDuplicatesWithinWatermark`, so state stays bounded. Order status is MERGEd with "newest event_time
wins", so out-of-order events can't regress a status. → `jobs/stream_events.py`, `transforms/events.py`

**6. Exactly-once from Kafka?**
Spark tracks Kafka offsets in the checkpoint, and the Delta sink commits each micro-batch atomically
with its batch id. After a crash, Spark replays the uncommitted batch and Delta ignores an
already-committed one. For foreachBatch, idempotency is my responsibility, which is why it's a MERGE.

**7. A Spark job got 5x slower. What do you do?**
Spark UI: join strategy (an unexpected sort-merge on a small table → broadcast), task duration skew
(AQE skew join or salting), spill (partition count or memory), files scanned (pruning broken, e.g. a
function wrapped around the partition column), small files (OPTIMIZE). `make benchmark` demonstrates
each. → `docs/spark-optimization.md`, `jobs/benchmark.py`

**8. How do you handle data skew?**
The data has whales on purpose: 5% of customers place about 30% of orders. First try AQE skew join (no
code change). Broadcast if one side is small. Salting for skewed aggregations or when AQE can't split
the partition. The benchmark compares no-AQE, AQE and salting.

**9. How do you decide what's a blocking vs warning quality check?**
Blocking when publishing would be wrong: duplicate keys, broken referential integrity, negative amounts.
Warning when it needs a human: volume anomaly, contact-data coverage. Every check has a threshold
because "100% referential integrity" is unrealistic in a live ERP. → `resources/quality/*.yaml`

**10. Define SLI, SLO, SLA with your examples.**
SLI = minutes since the newest session. SLO = ≤ 60 min for 99% of checks. SLA = consumers get data ≤ 2 h
old. And why 60 and not 5: append-mode sessions are final only after gap + watermark. → `docs/slos.md`

**11. How does this run on Azure?**
Terraform creates ADLS Gen2, Databricks + access connector, ADF, Event Hubs, Key Vault, Log Analytics
and role assignments. ADF copies Oracle through a self-hosted IR into `landing/`, then calls the
Databricks Jobs API. The bundle deploys the wheel and jobs per environment. Azure DevOps runs tests,
then Terraform + bundle deploy through dev → staging → prod with approvals.
→ `infra/`, `databricks.yml`, `adf/`, `azure-pipelines.yml`

**12. Dev / staging / prod differences?**
Only `resources/config/<env>.yaml` and env vars: paths, endpoints, sizes, thresholds. No `if env == prod`
in the code. Secrets are never in YAML.

**13. How do you review AI-generated code?**
Checklist in `docs/ai-review-log.md`: spec match, no `collect()`/UDFs, broadcast/skew, watermarks on
state, idempotent writes, UTC, secrets, tests. Then give a concrete example from your own log.

**14. What would you do next?**
Unity Catalog for governance and lineage, Schema Registry for event contracts, incremental and fuzzy
MDM, and a Flink sessionizer to compare latency against Spark's micro-batches.

## Be honest about scope
This is a personal project with synthetic data. It runs fully on Docker. The Azure configuration is
written and validated (Terraform validate in CI) but only deployed if you deploy it yourself. Say that
plainly in interviews; it reads as engineering maturity, not weakness.
