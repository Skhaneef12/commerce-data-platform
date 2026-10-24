"""Hourly incremental ingestion into bronze (Oracle watermarks + new CRM files).

Keeps bronze close to real time for the batch sources, so the daily run has
little left to extract. Overlapping runs are prevented with max_active_runs=1;
watermarks make every run pick up exactly where the last successful one ended.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from commerce_common import DEFAULT_ARGS, job

with DAG(
    dag_id="commerce_hourly_ingest",
    start_date=datetime(2026, 10, 1),
    schedule="5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 3, "execution_timeout": timedelta(minutes=40)},
    tags=["commerce", "bronze", "ingestion"],
    doc_md=__doc__,
) as dag:
    BashOperator(task_id="ingest_oracle", bash_command=job("ingest_oracle"))
    BashOperator(task_id="ingest_crm", bash_command=job("ingest_crm"))
