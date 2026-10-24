"""Shared helpers for the commerce DAGs (no imports from the pipeline package:
DAG parsing stays fast and doesn't need Spark on the scheduler)."""
from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import timedelta

log = logging.getLogger("commerce.alerts")


def job(name: str, *args: str) -> str:
    """Shell command for one pipeline job. COMMERCE_ENV picks the config (docker/staging/prod)."""
    return " ".join(["commerce-job", name, *args])


def alert_on_failure(context) -> None:
    """Structured alert line (picked up by log-based alerting) + optional Slack/Teams webhook."""
    ti = context["task_instance"]
    payload = {
        "alert": "airflow_task_failed",
        "dag": ti.dag_id,
        "task": ti.task_id,
        "logical_date": str(context.get("logical_date")),
        "try_number": ti.try_number,
        "log_url": ti.log_url,
        "runbook": "docs/runbooks/pipeline-failure.md",
    }
    log.error(json.dumps(payload))
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if url:
        req = urllib.request.Request(url, data=json.dumps({"text": json.dumps(payload)}).encode(),
                                     headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req, timeout=10)
        except Exception as exc:  # alerting must not mask the real failure
            log.warning("webhook failed: %s", exc)


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=1),
    "on_failure_callback": alert_on_failure,
}
