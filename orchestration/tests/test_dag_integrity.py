"""DAG integrity: imports, structure, and the scheduling settings the pipeline relies on."""
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"
sys.path.insert(0, str(DAGS))  # Airflow puts the dags folder on sys.path; mirror that here


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == {"commerce_daily", "commerce_hourly_ingest", "commerce_slo_monitor",
                                   "commerce_source_simulator"}


def test_daily_order_of_operations(dagbag):
    dag = dagbag.get_dag("commerce_daily")
    chain = ["build_silver", "silver_quality_gate", "build_mdm", "build_gold", "gold_quality_gate",
             "publish_mongo"]
    for upstream, downstream in zip(chain, chain[1:], strict=False):
        assert downstream in dag.get_task(upstream).downstream_task_ids, (upstream, downstream)
    assert {"bronze_catch_up.ingest_oracle", "bronze_catch_up.ingest_crm"} <= set(dag.task_ids)


def test_quality_gates_do_not_retry_and_everything_alerts(dagbag):
    dag = dagbag.get_dag("commerce_daily")
    assert dag.get_task("silver_quality_gate").retries == 0
    assert dag.get_task("gold_quality_gate").retries == 0
    for task in dag.tasks:
        assert task.on_failure_callback is not None, task.task_id


def test_no_concurrent_runs(dagbag):
    for dag in dagbag.dags.values():
        assert dag.max_active_runs == 1, dag.dag_id


def test_jobs_are_parameterised_by_logical_date(dagbag):
    dag = dagbag.get_dag("commerce_daily")
    for tid in ("build_silver", "build_gold", "silver_quality_gate", "gold_quality_gate"):
        assert "--date {{ ds }}" in dag.get_task(tid).bash_command
