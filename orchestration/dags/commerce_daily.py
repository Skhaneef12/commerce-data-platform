"""Daily commerce pipeline: bronze catch-up -> silver -> quality -> MDM -> gold -> quality -> serve.

Runs 02:00 UTC. A run with logical date `ds` builds that full UTC day (and
re-checks the previous few days for late changes). Every task is idempotent and
parameterised only by `ds`, so retries and backfills are safe:

    airflow dags backfill -s 2026-10-01 -e 2026-10-07 commerce_daily
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.latest_only import LatestOnlyOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from commerce_common import DEFAULT_ARGS, job

DS = "--date {{ ds }}"


def is_sunday(ds: str) -> bool:
    return datetime.fromisoformat(ds).weekday() == 6


with DAG(
    dag_id="commerce_daily",
    description="Bronze catch-up, silver, MDM, gold star schema, quality gates, MongoDB publish, SLOs",
    start_date=datetime(2026, 10, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,  # one day at a time: no concurrent MERGEs into the same tables
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(hours=4),
    tags=["commerce", "daily", "gold"],
    doc_md=__doc__,
) as dag:
    start = EmptyOperator(task_id="start")

    with TaskGroup("bronze_catch_up") as bronze:
        BashOperator(task_id="ingest_oracle", bash_command=job("ingest_oracle", DS))
        BashOperator(task_id="ingest_crm", bash_command=job("ingest_crm", DS))

    build_silver = BashOperator(task_id="build_silver", bash_command=job("build_silver", DS))
    silver_quality = BashOperator(task_id="silver_quality_gate", retries=0,
                                  bash_command=job("run_quality", "--layer silver", DS))
    build_mdm = BashOperator(task_id="build_mdm", bash_command=job("build_mdm", DS))

    build_gold = BashOperator(task_id="build_gold", bash_command=job("build_gold", DS, "--lookback-days 3"))
    gold_quality = BashOperator(task_id="gold_quality_gate", retries=0,
                                bash_command=job("run_quality", "--layer gold", DS))
    publish = BashOperator(task_id="publish_mongo", bash_command=job("publish_mongo", DS))

    latest = LatestOnlyOperator(task_id="latest_only")  # SLO checks describe "now", not backfills
    slo = BashOperator(task_id="batch_slo_check", retries=0, bash_command=job("check_slos", "--scope batch", DS))

    weekly = ShortCircuitOperator(task_id="is_sunday", python_callable=is_sunday, op_kwargs={"ds": "{{ ds }}"},
                                  ignore_downstream_trigger_rules=False)
    optimize = BashOperator(task_id="optimize_tables", bash_command=job("optimize_tables", DS),
                            execution_timeout=timedelta(hours=2))
    done = EmptyOperator(task_id="done", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    start >> bronze >> build_silver >> silver_quality >> build_mdm >> build_gold >> gold_quality >> publish
    publish >> latest >> slo >> done
    publish >> weekly >> optimize >> done
