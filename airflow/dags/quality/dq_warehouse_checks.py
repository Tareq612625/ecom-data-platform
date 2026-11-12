"""
### Run every warehouse data-quality rule after each gold build

Rules are YAML in `include/dq_rules/` — one mapped task per rule, so a new rule needs no DAG
change. Results go to `dq.rule_results`; findings open, refresh or auto-resolve rows in
`dq.exceptions`. The run fails (and notifies) only when a **P1** rule finds something **new**.

Starts whenever `dbt_build_core` publishes the asset `gold.core`.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.assets import DQ_RESULTS, GOLD_CORE
from ecom.defaults import START, default_args

with DAG(
    dag_id="dq_warehouse_checks",
    schedule=[GOLD_CORE],
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=1, execution_timeout=timedelta(minutes=10)),
    tags=["quality", "tier1"],
    doc_md=__doc__,
) as dag:

    @task
    def load_rules() -> list[dict]:
        from ecom.dq import load_rules

        return load_rules(layer="warehouse")

    @task(pool="clickhouse_heavy", map_index_template="{{ rule_id }}")
    def run_rule(rule: dict, ti=None) -> dict:
        from airflow.sdk import get_current_context

        from ecom.dq import execute_rule

        get_current_context()["rule_id"] = rule["id"]  # readable label for the mapped task
        return execute_rule(rule, run_id=ti.run_id)

    # fails the run on a new P1 finding (the alert); a retry can't change the finding
    @task(trigger_rule="all_done", outlets=[DQ_RESULTS], retries=0)
    def scorecard(results: list[dict]) -> dict:
        from ecom.dq import scorecard

        return scorecard(list(results))

    scorecard(run_rule.expand(rule=load_rules()))
