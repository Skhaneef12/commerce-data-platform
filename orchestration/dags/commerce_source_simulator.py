"""Demo only: simulates a day of source-system activity so the platform has fresh data.

  * Oracle ERP: order status changes, customer profile changes, new orders
  * CRM: a new daily export file in the landing zone

Paused by default. Turn it on in the Airflow UI when running the local stack.
"""
from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from commerce_common import DEFAULT_ARGS, job

with DAG(
    dag_id="commerce_source_simulator",
    start_date=datetime(2026, 10, 1),
    schedule="30 1 * * *",
    catchup=False,
    max_active_runs=1,  # overlapping runs would apply the same source changes twice
    is_paused_upon_creation=True,
    default_args={**DEFAULT_ARGS, "retries": 1},
    tags=["commerce", "demo"],
    doc_md=__doc__,
) as dag:
    BashOperator(task_id="oracle_daily_changes", bash_command=job("seed_oracle", "--incremental"))
    BashOperator(task_id="crm_daily_export", bash_command=job("export_crm", "--date {{ ds }}"))
