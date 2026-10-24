# AI-Assisted Development: Review Log

This project is built with GitHub Copilot and Claude. Generated code isn't merged as-is: it's reviewed
against the checklist below, and anything changed or rejected gets an entry here.

**How to use this file:** add a row whenever you change or reject an AI suggestion. The rows below are
*examples* of the kind of issue to look for in PySpark code. Replace them with your own as you work on the
project. They're the best interview stories you'll have about reviewing AI-generated code.

## Review checklist for generated PySpark / pipeline code
- [ ] **Matches the spec** (`docs/spec.md`, mapping YAML): join type, null handling, business rules
- [ ] **No driver-side data:** no `collect()` / `toPandas()` on large DataFrames, no Python loops over rows
- [ ] **No Python UDFs** where a built-in Spark function exists
- [ ] **Joins:** broadcast the small side; check for skew on hot keys
- [ ] **Streaming:** watermark on every stateful operator; checkpoint location set; idempotent sink
- [ ] **Idempotent writes:** MERGE with a sequence guard, `replaceWhere`, `txnAppId/txnVersion`; never blind `overwrite`
- [ ] **Time zones:** dates computed in UTC
- [ ] **Secrets:** nothing hard-coded; config via env/Key Vault
- [ ] **Tests:** a test fails if this logic breaks

## Entries
| Date | File | AI suggested | Problem | Change made |
|---|---|---|---|---|
| _example_ | `jobs/stream_events.py` | `dropDuplicates("event_id")` on the stream | No watermark, so the dedup state grows forever | `withWatermark` + `dropDuplicatesWithinWatermark` |
| _example_ | `jobs/build_gold.py` | `mode("overwrite")` on the fact table | Deletes every other date | `replaceWhere` on the rebuilt `order_date` values |
| _example_ | `transforms/gold.py` | inner join fact → dim_customer on master id only | Joins every SCD2 version, multiplying revenue | point-in-time condition on `valid_from/valid_to` |
| _example_ | `io/delta.py` | MERGE without deduplicating the source | Fails when one key appears twice in a batch | `latest_per_key` before MERGE |
