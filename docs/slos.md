# Service Level Objectives

**SLI:** what we measure. **SLO:** the target. **SLA:** the commitment to consumers (here, the BI and
customer-360 consumers) that the SLO protects, with a margin.

| # | SLI (how it's measured) | SLO | SLA to consumers | Enforced by |
|---|---|---|---|---|
| 1 | **Streaming freshness:** minutes since the newest `customer_sessions.session_end` / `order_status.status_ts` | ≤ 60 min, 99% of 15-min checks per month | ≤ 2 h | `check_slos --scope streaming` every 15 min, Prometheus `StreamingFreshnessSLOBreach` |
| 2 | **Gold freshness:** hours since `build_gold` last succeeded | ≤ 26 h | yesterday's data by 06:00 UTC | `GoldTableStale` alert, Airflow `dagrun_timeout`, Databricks run-duration health rule |
| 3 | **Completeness:** distinct orders for yesterday in `fact_order_lines` | ≥ `min_daily_orders` (env-specific) | | `check_slos --scope batch` |
| 4 | **Quality:** blocking (error) DQ checks passing per run | 100% | bad data is never published | `run_quality` gate (task fails, downstream doesn't run) |
| 5 | **Quality thresholds:** share of rows passing each threshold check (e.g. referential integrity ≥ 99.9%) | per rule in `resources/quality/*.yaml` | | `commerce_dq_check_pass_ratio` |
| 6 | **Volume anomaly:** today's row count vs trailing 7-run average | within ±60% | | `volume_anomaly` (warn) |

## Why 60 minutes and not 5?

A session is written only when it can no longer change: after its 30-minute inactivity gap *and* the
10-minute watermark have passed. So even a healthy stream is at least ~40 minutes behind on
`session_end`. The SLO reflects the design. A tighter SLO would need a different output mode (update
mode with a mutable sink), which is a trade-off, not a free improvement.

## Error budget

SLO 1 at 99% of checks = **about 29 breached checks (~7 h) per month**. If the budget is used up:
freeze non-urgent changes to the streaming job and fix reliability first.

## Alert routing

| Severity | Examples | Goes to |
|---|---|---|
| `page` | freshness breach, gold stale, blocking DQ failure, job failure | on-call (PagerDuty/Teams webhook) |
| `ticket` | DQ warnings, rising Kafka lag | team channel, handled in working hours |

Every alert links a runbook in [`runbooks/`](runbooks).

## Where to see it

* Grafana → **Commerce Data Platform - Pipelines & SLOs** (http://localhost:3000)
* Prometheus → Alerts (http://localhost:9090/alerts)
* Delta table `<lake>/quality/results`: full DQ history for trend queries
