# Commerce Data Platform (PySpark · Delta Lake · Kafka · Airflow · Azure)

An end-to-end data platform for commerce data: **orders, quotes, subscriptions, products, pricing and
customer master data**. Ten sources flow through a bronze/silver/gold lakehouse into a star schema, a
customer-360 serving layer and SLO-monitored pipelines. It runs fully on Docker, and ships
Azure-ready infrastructure and deployment code (Terraform, Databricks Asset Bundle, Data Factory,
Azure DevOps).

```mermaid
flowchart LR
  ORA[(Oracle ERP<br/>7 tables)] -- JDBC watermark / ADF --> B[Bronze<br/>append-only Delta]
  CRM[/CRM CSV drops/] -- exactly-once file stream --> B
  KAF{{Kafka<br/>clicks + order events}} -- Structured Streaming --> B
  B -- YAML mappings + MERGE --> S[Silver<br/>clean, deduplicated]
  S -- match + survive --> MDM[MDM golden records]
  MDM --> G[Gold star schema<br/>SCD2 dim_customer, fact_order_lines]
  S --> G
  G --> M[(MongoDB<br/>customer_360)]
  S & G -. quality gates .-> DQ[DQ results]
  B & S & G -. metrics .-> P[Prometheus + Grafana<br/>SLO alerts]
```

## What it demonstrates

| Area | Implementation | Where |
|---|---|---|
| **Python / PySpark** | Typed, tested transformation library; no UDFs; one job entry point | `src/commerce_platform/` |
| **SQL** | Spark SQL expressions in mappings, Oracle DDL and incremental queries, SQL in runbooks | `resources/mappings`, `resources/sql`, `io/jdbc.py` |
| **Batch ingestion (Oracle)** | Watermark extraction with a safety lag, parallel JDBC range reads, fetchsize tuning | `jobs/ingest_oracle.py`, `io/jdbc.py` |
| **File ingestion** | Exactly-once CSV ingestion (`availableNow` file stream), quarantine with reasons | `jobs/ingest_crm.py` |
| **Streaming (Kafka)** | Structured Streaming: raw bronze, watermarks, `session_window`, `dropDuplicatesWithinWatermark`, foreachBatch MERGE, exactly-once sinks, metrics listener | `jobs/stream_events.py` |
| **Delta Lake** | MERGE with sequence guard, SCD2 MERGE, `replaceWhere`, OPTIMIZE / Z-ORDER / VACUUM, idempotent `txnVersion` writes | `io/delta.py`, `jobs/optimize_tables.py` |
| **Spark job optimization** | Partition pruning, broadcast joins, AQE skew handling, salting, compaction; **benchmarks you can run** | `docs/spark-optimization.md`, `jobs/benchmark.py` |
| **Data modeling** | Kimball star schema, SCD2 with point-in-time joins, aggregates | `transforms/gold.py`, `docs/data-model.md` |
| **Schema design + source-to-target mapping** | Metadata-driven silver from YAML; mapping docs generated and checked in CI | `resources/mappings/`, `docs/source-to-target-mapping.md` |
| **MDM** | Standardize → deterministic transitive matching → survivorship → crosswalk | `transforms/mdm.py`, `docs/adr/0003...` |
| **Data quality** | Config-driven engine, 9 check types, thresholds, error/warn severities, volume anomaly, results history | `quality/engine.py`, `resources/quality/` |
| **Orchestration** | Airflow: daily, hourly, SLO-monitor DAGs; task groups, retries/backoff, quality gates, failure alerts, backfills | `orchestration/dags/` |
| **MongoDB** | Serving layer, idempotent upserts | `jobs/publish_mongo.py` |
| **Observability, SLAs/SLOs/SLIs** | Prometheus metrics, alert rules with runbooks, Grafana dashboard, JSON logs (Splunk/Datadog examples) | `observability/`, `docs/slos.md` |
| **On-call / RCA** | Runbooks for job failure, DQ failure, SLO breach, streaming lag | `docs/runbooks/` |
| **Azure** | Terraform: ADLS Gen2, Databricks + access connector, ADF, Event Hubs, Key Vault, Log Analytics, RBAC | `infra/terraform/` |
| **Databricks** | Asset Bundle: wheel, daily / continuous streaming / maintenance jobs, dev/staging/prod targets | `databricks.yml`, `databricks/resources/` |
| **Azure Data Factory** | Oracle → ADLS landing via self-hosted IR, then triggers Databricks | `adf/` |
| **CI/CD** | GitHub Actions (lint, tests, DAGs, Terraform, Prometheus rules, Docker builds); Azure DevOps multi-stage with approvals | `.github/workflows/ci.yml`, `azure-pipelines.yml` |
| **Engineering practices** | pytest (unit, Spark, Delta, end-to-end), ruff, pre-commit, environment config, ADRs, spec-first | `tests/`, `docs/spec.md`, `docs/adr/` |
| **AI-assisted engineering** | Review checklist and log for Copilot/Claude output | `docs/ai-review-log.md` |

## Quick start (local)

**Needs:** Docker with ~10 GB RAM. For running tests outside Docker: Python 3.11 and Java 17.

```bash
make up          # Oracle, Kafka, MongoDB, streaming job, Airflow, Prometheus, Pushgateway, Grafana
make seed        # create + load the Oracle ERP (2k customers, 20k orders) and drop a CRM file
make produce     # stream click + order events for 10 minutes (another terminal)
make pipeline    # run the daily pipeline once end to end (or trigger commerce_daily in Airflow)
make day         # simulate a day of source changes, then run the pipeline again (SCD2, MERGE, watermarks)
make benchmark   # Spark optimization experiments
```

| UI | URL |
|---|---|
| Airflow | http://localhost:8080 (user `admin`, password in `docker compose logs airflow`) |
| Grafana | http://localhost:3000 (dashboard: *Commerce Data Platform - Pipelines & SLOs*) |
| Prometheus alerts | http://localhost:9090/alerts |

## Tests

```bash
pip install -e ".[dev]"
make test-fast   # unit + Spark tests, no internet needed
make test        # + Delta MERGE/SCD2 tests and the end-to-end pipeline test (downloads Delta jars once)
```

The end-to-end test generates synthetic sources, runs the real jobs (silver → MDM → quality → gold →
quality), checks the results, then re-runs everything to prove idempotency.

## Repository layout

```
src/commerce_platform/
  config.py, spark.py, log.py, metrics.py   runtime: env config, Spark+Delta session, JSON logs, Prometheus
  io/          delta.py (MERGE, SCD2, replaceWhere), jdbc.py (incremental Oracle), state.py (watermarks)
  transforms/  events.py (streaming), mdm.py (matching), gold.py (star schema)
  quality/     engine.py (config-driven checks)
  jobs/        one module per job; all run through `commerce-job <name>`
  generators/  synthetic Oracle data, CRM files, Kafka events
  resources/   config/<env>.yaml, mappings/*.yaml, quality/*.yaml, sql/oracle_ddl.sql
orchestration/  Airflow DAGs + DAG tests
observability/  Prometheus config + alert rules, Grafana dashboard, Splunk/Datadog examples
infra/terraform Azure infrastructure (per-env tfvars)
databricks.yml, databricks/   Databricks Asset Bundle
adf/            Azure Data Factory pipeline, datasets, linked services, trigger
docker/         platform + Airflow images
docs/           architecture, data model, S2T mapping, SLOs, Spark optimization, runbooks, ADRs, spec
tests/          unit / spark / delta (incl. end-to-end)
```

## Jobs

```
commerce-job <job> [--env dev|docker|staging|prod] [--date yyyy-mm-dd] [job options]
```
| Job | What it does |
|---|---|
| `seed_oracle`, `export_crm`, `produce_events` | synthetic source data (initial load + incremental changes) |
| `ingest_oracle` | Oracle → bronze, incremental (or ADF landing files in Azure) |
| `ingest_crm` | CRM CSV → bronze, exactly once; bad rows → quarantine |
| `stream_events` | Kafka → bronze → sessions + order status (continuous) |
| `build_silver` | bronze → silver via YAML mappings + MERGE |
| `build_mdm` | customer golden records + crosswalk |
| `build_gold` | dims (SCD2), fact, aggregates, customer 360 |
| `run_quality --layer silver\|gold` | quality gate |
| `publish_mongo` | customer 360 → MongoDB |
| `check_slos --scope streaming\|batch` | SLIs vs SLOs |
| `optimize_tables` | OPTIMIZE / Z-ORDER / VACUUM |
| `benchmark` | Spark optimization experiments |

## Docs

[Architecture](docs/architecture.md) · [Data model](docs/data-model.md) ·
[Source-to-target mapping](docs/source-to-target-mapping.md) · [SLOs](docs/slos.md) ·
[Spark optimization](docs/spark-optimization.md) · [Runbooks](docs/runbooks) · [ADRs](docs/adr) ·
[Spec](docs/spec.md) · [Interview guide](docs/interview-guide.md) · [AI review log](docs/ai-review-log.md)

## Scope note

A personal project with synthetic data. Everything runs locally on Docker. The Azure code is complete
and CI-validated (`terraform validate`) but isn't deployed by default; deploying it needs an Azure
subscription and costs money while Databricks / ADF run.
