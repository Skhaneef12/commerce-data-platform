# Spec: Commerce Data Platform

The spec comes before the code (spec-driven development). Changes to behaviour start as a change here
(or in the YAML specs it points to), then go to implementation and tests.

## 1. Problem
Sales, finance and marketing each see a different "customer" and different revenue numbers, because
ERP and CRM aren't reconciled and reports are built from raw extracts. We need one governed platform
that delivers trusted, timely customer and commerce data.

## 2. Users and outputs
| User | Needs | Output |
|---|---|---|
| Finance / BI | daily revenue by category & channel; history by customer segment | `gold.agg_daily_revenue`, star schema |
| Sales ops | one view per customer: orders, subscriptions, open quotes | `gold.customer_360` → MongoDB |
| Marketing | engagement (sessions) next to purchases | `silver.customer_sessions`, `customer_360.sessions_30d` |
| Data engineering | reliability, observability, cheap re-runs | SLOs, DQ results, metrics, runbooks |

## 3. Sources (data contracts)
| Source | Contract | Arrival |
|---|---|---|
| Oracle ERP: customers, products, price_list, orders, order_lines, quotes, subscriptions | `resources/sql/oracle_ddl.sql`; every table has `UPDATED_AT` | hourly incremental |
| CRM export | `ingest_crm.CRM_SCHEMA`; `crm_id`, `last_modified` required | daily file |
| `clickstream.events` | `transforms/events.CLICK_SCHEMA`, keyed by customer, ≤10 min late | continuous |
| `order.events` | `transforms/events.ORDER_EVENT_SCHEMA`, keyed by order, may duplicate/arrive out of order | continuous |

## 4. Functional requirements
| ID | Requirement | Verified by |
|---|---|---|
| FR1 | Incremental Oracle extraction never skips or double-counts a change (watermark moved after commit, safety lag) | `test_incremental_query_window`, `test_upper_bound_applies_safety_lag`, `test_watermark_roundtrip` |
| FR2 | Each CRM file is ingested exactly once; bad rows quarantined with a reason | `test_crm_rows_split_into_valid_and_quarantine` |
| FR3 | Silver holds the newest version per key regardless of arrival order; re-runs are no-ops | `test_merge_upsert_newest_wins_and_is_idempotent` |
| FR4 | Silver transformations are defined in reviewed YAML mappings; docs are generated from them | `test_all_mappings_are_valid...`, CI docs check |
| FR5 | ERP/CRM records of one person get one master id (email, or phone + last name; transitive) | `tests/spark/test_mdm.py` (7 scenarios) |
| FR6 | Customer changes create SCD2 versions; facts join the version valid at order time | `test_scd2_creates_versions_only_on_change`, `test_point_in_time_join...` |
| FR7 | Streaming status overrides ERP status only when newer | `test_streaming_status_overrides_only_when_newer` |
| FR8 | Cancelled orders don't count as revenue; all amounts normalized to USD | `test_daily_revenue_excludes_cancelled_orders`, `test_amounts_discounts_and_fx` |
| FR9 | Blocking quality failures stop publishing | `run_quality` raises `QualityGateError`; DAG gates have `retries=0` |
| FR10 | The whole pipeline is idempotent | `test_full_pipeline` (re-run gives identical totals) |

## 5. Non-functional requirements
* SLOs: see [slos.md](slos.md).
* Security: no secrets in code or YAML; Key Vault / secret scopes; managed identities; least-privilege roles (Terraform).
* Portability: same code local and on Azure; only config differs.
* Cost: job clusters (not all-purpose), autoscaling, weekly compaction, pre-aggregated gold.

## 6. Out of scope (next)
* Probabilistic MDM matching; incremental MDM.
* Unity Catalog governance (grants, lineage) on top of the Delta tables.
* Schema Registry (Avro) for Kafka topics.
* Flink / Kafka Streams variant of the sessionizer for latency comparison.
