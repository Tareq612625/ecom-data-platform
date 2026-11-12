"""
### COD remittance: did the couriers hand over the cash they collected?

Starts when new courier remittance files are loaded (asset `ext.courier_remittances`).
Delivered COD parcels of the last 30 days get an outcome in `dq.remittance_match`:
remitted, short_paid, overdue (no remittance 7 days after delivery) or pending.
Overdue and short-paid parcels open **DQ-005** exceptions (P1).
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.assets import EXT_REMITTANCES
from ecom.defaults import START, default_args

with DAG(
    dag_id="recon_cod_remittance_daily",
    schedule=[EXT_REMITTANCES],
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(execution_timeout=timedelta(minutes=20)),
    tags=["quality", "reconciliation", "finance", "tier1"],
    doc_md=__doc__,
) as dag:

    @task(pool="clickhouse_heavy")
    def match() -> dict:
        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.recon import match_remittances

        return match_remittances(ClickHouseHook().get_client())

    # fails the run on a new P1 finding (the alert); a retry can't change the finding
    @task(retries=0)
    def report(result: dict) -> dict:
        from ecom.dq import scorecard

        return scorecard([result["rule"]]) | {"outcomes": result["outcomes"]}

    report(match())
