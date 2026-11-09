"""
### Build and test the warehouse every 15 minutes (dbt via Cosmos)

Staging views, SCD2 intermediates, the gold star schema and live marts. Cosmos turns every dbt
model and its tests into Airflow tasks, so a failing model retries on its own and lineage shows
per model. The finance mart is excluded: it publishes through `dbt_build_finance_wap`.

Emits the asset `gold.core`, which starts `dq_warehouse_checks`.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task
from cosmos import DbtTaskGroup, RenderConfig
from cosmos.constants import LoadMode, TestBehavior

from ecom.assets import GOLD_CORE
from ecom.dbt import cosmos_configs
from ecom.defaults import START, default_args

project, profile, execution = cosmos_configs("prod")

with DAG(
    dag_id="dbt_build_core",
    schedule="*/15 * * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=default_args(retries=1, execution_timeout=timedelta(minutes=10)),
    tags=["transform", "dbt", "tier1"],
    doc_md=__doc__,
) as dag:
    gold = DbtTaskGroup(
        group_id="gold",
        project_config=project,
        profile_config=profile,
        execution_config=execution,
        render_config=RenderConfig(
            select=["tag:staging", "tag:intermediate", "tag:core", "tag:live"],
            test_behavior=TestBehavior.AFTER_EACH,
            load_method=LoadMode.DBT_LS,
        ),
        operator_args={"pool": "clickhouse_heavy"},
    )

    @task(outlets=[GOLD_CORE])
    def publish_gold(ti=None) -> dict:
        """Mark gold as refreshed; downstream DAGs scheduled on `gold.core` start now."""
        return {"run_id": ti.run_id}

    gold >> publish_gold()
