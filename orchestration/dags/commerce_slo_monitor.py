"""Streaming freshness SLO, checked every 15 minutes.

Fails (and alerts) if the newest customer session or order-status event is
older than the SLO (60 minutes by default). Prometheus alert rules watch the
same metric; this DAG is the backstop that also pages through Airflow.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from commerce_common import DEFAULT_ARGS, job

with DAG(
    dag_id="commerce_slo_monitor",
    start_date=datetime(2026, 10, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 0, "execution_timeout": timedelta(minutes=10)},
    tags=["commerce", "slo", "streaming"],
    doc_md=__doc__,
) as dag:
    BashOperator(task_id="streaming_freshness", bash_command=job("check_slos", "--scope streaming"))
