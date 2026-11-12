"""
### Did every row reach the warehouse? (store vs warehouse, per closed hour)

15 minutes after each hour, compares row counts and money sums of the previous hour between
SQL Server and ClickHouse silver — one mapped task per table, through the `oltp_read` pool so
the store is never overloaded. Any mismatch opens **DQ-014** (P1) and pages on-call.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.defaults import START, default_args
from ecom.recon import COMPLETENESS_TABLES

with DAG(
    dag_id="recon_completeness_hourly",
    schedule="15 * * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=2, execution_timeout=timedelta(minutes=5)),
    tags=["quality", "reconciliation", "pipeline", "tier1"],
    doc_md=__doc__,
) as dag:

    @task
    def hour_window(logical_date=None, dag_run=None) -> dict:
        import pendulum

        # a manual run has no logical date in Airflow 3: use the time the run was due instead
        due = pendulum.instance(logical_date or dag_run.run_after).in_timezone("UTC")
        end = due.replace(minute=0, second=0, microsecond=0)
        return {"start": (end - timedelta(hours=1)).naive().isoformat(), "end": end.naive().isoformat()}

    @task(pool="oltp_read", map_index_template="{{ table_name }}")
    def compare(table: str, window: dict) -> dict:
        from datetime import datetime

        from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
        from airflow.sdk import get_current_context

        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.recon import compare_hour

        get_current_context()["table_name"] = table
        return compare_hour(table, datetime.fromisoformat(window["start"]), datetime.fromisoformat(window["end"]),
                            MsSqlHook(mssql_conn_id="oltp_read"), ClickHouseHook().get_client())

    @task(trigger_rule="all_done")
    def verdict(results: list[dict]) -> dict:
        from ecom.dq import record, rule_by_id, scorecard

        rows = [{"ref": f"{r['table']}:{r['hour']}", "order_id": None,
                 "amount": abs(r["source_amount"] - r["warehouse_amount"]),
                 "detail": f"{r['table']} {r['hour']}: store {r['source_rows']} rows, "
                           f"warehouse {r['warehouse_rows']} rows"}
                for r in results if r and not r["matched"]]
        return scorecard([record(rule_by_id("DQ-014"), rows)])

    window = hour_window()
    verdict(compare.partial(window=window).expand(table=list(COMPLETENESS_TABLES)))
