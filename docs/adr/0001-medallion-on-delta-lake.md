# ADR 0001: Medallion architecture on Delta Lake

**Status:** accepted

## Context
Ten sources (7 Oracle tables, a CRM file feed, 2 event streams) with different arrival patterns. Consumers
need cleaned history, a customer-centric model and fast serving. We must be able to re-run, backfill and
audit any day.

## Decision
Bronze / silver / gold layers, all stored as Delta Lake tables on ADLS Gen2 (locally on disk).

* **Bronze is append-only** with ingestion metadata, so silver can always be rebuilt and every change is auditable.
* **Silver uses MERGE with a sequence guard**, giving idempotent, order-independent upserts.
* **Gold uses replaceWhere and SCD2 MERGE**: atomic partition rewrites and history.

## Why Delta (vs plain Parquet, Iceberg)
* ACID MERGE / replaceWhere: no partial writes visible to readers; safe concurrent readers.
* Streaming source **and** sink: one table format for batch and streaming.
* Time travel for debugging and rollback; OPTIMIZE / Z-ORDER / data skipping for performance.
* First-class on Databricks (the Azure target). Iceberg would also work; Delta was chosen for Databricks integration.

## Consequences
* Need OPTIMIZE / VACUUM maintenance (weekly job).
* Small-file risk from streaming and frequent MERGEs is mitigated by compaction and optimized writes.
