# Architecture

## Goals

1. **One trusted view of each customer** across ERP and CRM (MDM), with history (SCD2).
2. **Commerce analytics** (orders, revenue, subscriptions, quotes) in a star schema.
3. **Near-real-time signals** (sessions, order status) from event streams.
4. **Trustworthy by design:** quality gates, freshness SLOs, idempotent re-runs, alerting.
5. **Same code everywhere:** laptop (Docker) → Azure (Databricks + ADF), only config differs.

## Data flow

```mermaid
flowchart LR
  subgraph Sources
    ORA[(Oracle ERP<br/>7 tables)]
    CRM[/CRM CSV drops/]
    K1{{Kafka: clickstream.events}}
    K2{{Kafka: order.events}}
  end

  subgraph Bronze["Bronze (append-only, replayable)"]
    B1[oracle_* tables<br/>+ _ingested_at, _batch_id]
    B2[crm_customers]
    B3[kafka_events raw]
    Q1[(quarantine)]
  end

  subgraph Silver["Silver (clean, typed, deduplicated)"]
    S1[orders, order_lines, products,<br/>price_list, quotes, subscriptions]
    S2[customers + crm_customers]
    S3[customer_master + customer_xref<br/>MDM golden records]
    S4[customer_sessions]
    S5[order_status]
  end

  subgraph Gold["Gold (star schema + serving)"]
    G1[dim_customer SCD2]
    G2[dim_product, dim_date]
    G3[fact_order_lines]
    G4[agg_daily_revenue]
    G5[customer_360]
  end

  ORA -- "JDBC watermark (local)<br/>ADF copy (Azure)" --> B1
  CRM -- "file stream, availableNow" --> B2
  CRM -. bad rows .-> Q1
  K1 & K2 -- "Structured Streaming" --> B3
  B1 -- "metadata-driven mapping<br/>MERGE (newest wins)" --> S1 & S2
  B2 --> S2
  S2 -- "match + survive" --> S3
  B3 -- "watermark + session_window" --> S4
  B3 -- "dedup + foreachBatch MERGE" --> S5
  S3 --> G1
  S1 --> G2 & G3
  S5 --> G3
  G1 & G2 --> G3 --> G4
  S3 & G3 & S1 & S4 --> G5
  G5 -- "upsert by _id" --> MONGO[(MongoDB)]
```

## Layers and their contracts

| Layer | Purpose | Write pattern | Guarantees |
|---|---|---|---|
| **Landing** | Files as delivered (CRM CSV; ADF Parquet in Azure) | external | none; raw |
| **Bronze** | Every extracted version, plus ingestion metadata | append, partitioned by `_ingest_date` | complete history; silver can always be rebuilt |
| **Silver** | Cleaned, typed, one row per business key | `MERGE` with a sequence guard | latest version, idempotent, quality-gated |
| **Gold** | Business model (star schema) + serving tables | `replaceWhere` per date / SCD2 `MERGE` | point-in-time correct, quality-gated |
| **Serving** | MongoDB `customer_360` for apps and APIs | upsert by `_id` | never half-empty |

## Batch and streaming

* **Batch** (Airflow `commerce_daily`, or Databricks Workflows in Azure): bronze catch-up → silver →
  quality gate → MDM → gold → quality gate → publish → SLO check. Weekly `OPTIMIZE` / `VACUUM`.
* **Hourly** (`commerce_hourly_ingest`): incremental Oracle extraction and new CRM files.
* **Streaming** (always on): Kafka → bronze → sessions and order status, with exactly-once Delta sinks.
* **Batch and streaming meet in gold:** `fact_order_lines` takes the streaming order status when it's
  newer than the ERP extract.

## Local vs Azure

| Concern | Local (Docker) | Azure |
|---|---|---|
| Storage | `lake` volume, Delta | ADLS Gen2 (HNS), Delta |
| Oracle extract | JDBC with watermarks (`ingest_mode: jdbc`) | ADF Copy via self-hosted IR → `landing/` (`ingest_mode: landing`) |
| Events | Apache Kafka | Event Hubs (Kafka endpoint, SASL_SSL) |
| Compute | Spark local mode in the job container | Databricks job clusters (DBR 15.4 LTS) |
| Orchestration | Airflow | ADF trigger → Databricks Workflows (bundle) |
| Secrets | `.env` | Key Vault → Databricks secret scope |
| Metrics / alerts | Pushgateway → Prometheus → Grafana | Azure Monitor / Log Analytics (diagnostic settings) |
| Deploy | `docker compose up` | Terraform + Databricks Asset Bundle via Azure DevOps |

The job code is identical in both. `resources/config/<env>.yaml` plus environment variables decide paths,
endpoints and sizing.

## Key design decisions

See [`adr/`](adr): medallion + Delta (0001), the custom config-driven quality engine (0002),
deterministic MDM matching (0003).
