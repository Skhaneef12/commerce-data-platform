"""Pipeline metrics for Prometheus (via Pushgateway) -> Grafana dashboards and alerts.

Batch jobs are short-lived, so they push their metrics to the Pushgateway when
they finish; Prometheus scrapes the gateway. When metrics are disabled (CI, or
Azure where Azure Monitor is used) every call is a no-op.

Metric names (see observability/prometheus/rules/slo_alerts.yml):
  commerce_job_duration_seconds{job}
  commerce_job_last_success_timestamp_seconds{job}
  commerce_job_failures_total{job}
  commerce_rows_written{job,table}
  commerce_dq_check_passed{table,check,severity}      1 = pass, 0 = fail
  commerce_dq_check_pass_ratio{table,check}
  commerce_freshness_lag_minutes{table}
  commerce_stream_input_rows_per_second{query}
  commerce_stream_offsets_behind_latest{query}
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field

from prometheus_client import CollectorRegistry, Counter, Gauge, push_to_gateway

log = logging.getLogger("commerce.metrics")


@dataclass
class JobMetrics:
    job: str
    enabled: bool
    pushgateway: str
    registry: CollectorRegistry = field(default_factory=CollectorRegistry)

    def __post_init__(self) -> None:
        r = self.registry
        self.duration = Gauge("commerce_job_duration_seconds", "Job wall time", ["job"], registry=r)
        self.last_success = Gauge(
            "commerce_job_last_success_timestamp_seconds", "Unix time of last success", ["job"], registry=r
        )
        self.failures = Counter("commerce_job_failures", "Job failures", ["job"], registry=r)
        self.rows = Gauge("commerce_rows_written", "Rows written per table", ["job", "table"], registry=r)
        self.dq_passed = Gauge(
            "commerce_dq_check_passed", "1 if the check passed", ["table", "check", "severity"], registry=r
        )
        self.dq_ratio = Gauge(
            "commerce_dq_check_pass_ratio", "Share of rows passing", ["table", "check"], registry=r
        )
        self.freshness = Gauge(
            "commerce_freshness_lag_minutes", "Minutes since newest record", ["table"], registry=r
        )
        self.stream_rate = Gauge(
            "commerce_stream_input_rows_per_second", "Streaming input rate", ["query"], registry=r
        )
        self.stream_behind = Gauge(
            "commerce_stream_offsets_behind_latest", "Max Kafka offsets behind latest", ["query"], registry=r
        )
        self.stream_batch_ms = Gauge(
            "commerce_stream_batch_duration_ms", "Micro-batch duration", ["query"], registry=r
        )

    def push(self) -> None:
        if not self.enabled or not self.pushgateway:
            return
        try:
            push_to_gateway(self.pushgateway, job=self.job, registry=self.registry, timeout=5)
        except Exception as exc:  # metrics must never fail a pipeline
            log.warning("metrics push failed: %s", exc)
