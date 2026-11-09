"""
### Reverse ETL: warehouse decisions back into the store (every 10 minutes)

Writes to SQL Server schema `ops` with a login that can write nothing else:

* `ops.order_risk_flags` — unshipped COD orders with a refusal risk ≥ 0.35 (call to confirm)
* `ops.restock_recommendations` — SKUs with less than 3 days of stock left
* `ops.dq_exceptions` — open data-quality exceptions, for support and finance tooling
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.defaults import START, default_args

RISK_THRESHOLD = 0.35

with DAG(
    dag_id="reverse_etl_ops",
    schedule="*/10 * * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=2, execution_timeout=timedelta(minutes=5)),
    tags=["serve", "reverse-etl"],
    doc_md=__doc__,
) as dag:

    @task(pool="oltp_write")
    def order_risk_flags() -> int:
        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.reverse_etl import push_order_risk

        rows = ClickHouseHook().rows(
            "SELECT order_id, risk_score, model_version, top_reasons FROM gold.cod_call_list "
            "WHERE risk_score >= {t:Float64} LIMIT 500", {"t": RISK_THRESHOLD})
        return push_order_risk(rows)

    @task(pool="oltp_write")
    def restock_recommendations() -> int:
        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.reverse_etl import replace_restock

        rows = ClickHouseHook().rows(
            "SELECT sku_id, warehouse_id, recommended_qty, days_of_cover, demand_per_day "
            "FROM gold.stockout_risk WHERE at_risk AND recommended_qty > 0 ORDER BY days_of_cover LIMIT 1000")
        return replace_restock(rows)

    @task(pool="oltp_write")
    def dq_exceptions() -> int:
        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.reverse_etl import push_exceptions

        rows = ClickHouseHook().rows(
            "SELECT exception_id, rule_id, severity, order_id, status, money_at_risk, detail, first_seen "
            "FROM dq.exceptions FINAL WHERE updated_at >= now() - INTERVAL 1 DAY")
        return push_exceptions(rows)

    [order_risk_flags(), restock_recommendations(), dq_exceptions()]
