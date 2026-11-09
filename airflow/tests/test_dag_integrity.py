"""DAG integrity: every DAG imports, and platform DAGs follow the standards in docs/04-airflow.md §5.

Runs inside the Airflow image (CI and locally):
    docker compose run --rm --no-deps airflow-scheduler bash -c "pip install -q pytest && pytest -q /opt/airflow/tests"
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

# Cosmos caches `dbt ls` in an Airflow Variable (metadata DB); this test runs without a database.
os.environ.setdefault("AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS", "False")

DAGS_FOLDER = Path(os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", "/opt/airflow/dags"))

try:  # Airflow 3.2: the DAG processor parses with BundleDagBag, which puts the bundle on sys.path
    from airflow.dag_processing.dagbag import BundleDagBag

    def _load():
        return BundleDagBag(dag_folder=DAGS_FOLDER, bundle_path=DAGS_FOLDER)
except ImportError:  # pragma: no cover - older Airflow
    from airflow.models.dagbag import DagBag

    def _load():
        sys.path.append(str(DAGS_FOLDER))
        return DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)

PLATFORM_DAGS = {
    # platform and source
    "seed_ecom_history", "run_scenario", "cdc_health_check", "ingest_external_reports",
    # transform
    "dbt_build_core", "dbt_build_finance_wap",
    # quality and reconciliation
    "dq_warehouse_checks", "dq_triage_realtime", "recon_payments_daily", "recon_cod_remittance_daily",
    "recon_completeness_hourly",
    # ML, serving, ops
    "ml_demand_forecast", "ml_rto_model", "reverse_etl_ops", "lake_export_daily", "daily_business_report",
    "clickhouse_maintenance",
}


@pytest.fixture(scope="module")
def dagbag():
    return _load()


def test_no_import_errors(dagbag):
    assert not dagbag.import_errors, dagbag.import_errors


def test_platform_dags_present(dagbag):
    assert set(dagbag.dag_ids) >= PLATFORM_DAGS


@pytest.mark.parametrize("dag_id", sorted(PLATFORM_DAGS))
def test_platform_dag_standards(dagbag, dag_id):
    dag = dagbag.dags[dag_id]  # get_dag() would query the metadata DB
    assert dag.tags, "every DAG needs tags"
    assert dag.doc_md, "every DAG needs doc_md"
    assert not dag.catchup
    for task in dag.tasks:
        assert task.owner == "data-platform", f"{task.task_id}: owner"
        assert task.execution_timeout is not None, f"{task.task_id}: execution_timeout"
