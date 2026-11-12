"""
### Three-way match: orders ↔ payments ↔ gateway settlements

Runs on Bangladesh banking days (custom timetable) at 11:00 Dhaka, after the gateways' files
have landed. Every capture of the last 10 days gets an outcome in `dq.settlement_match`:

| Outcome | Meaning |
|---|---|
| M1_matched | order, payment and settlement agree |
| E1_missing_in_store | gateway settled money the store never recorded → **DQ-003, missing transaction** |
| E2_not_settled | store captured, gateway never settled after 2 days → **E2** |
| E3_amount_mismatch | amounts differ |
| E5_cancelled_not_refunded | settled, then cancelled without a refund |
| pending | too recent to judge |
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.defaults import START, default_args
from ecom.timetables import BangladeshBankingDaysTimetable

with DAG(
    dag_id="recon_payments_daily",
    schedule=BangladeshBankingDaysTimetable(hour=11),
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
        from ecom.recon import match_settlements

        return match_settlements(ClickHouseHook().get_client())

    # fails the run on a new P1 finding (the alert); a retry can't change the finding
    @task(retries=0)
    def report(result: dict) -> dict:
        from ecom.dq import scorecard

        return scorecard(result["rules"]) | {"outcomes": result["outcomes"]}

    report(match())
