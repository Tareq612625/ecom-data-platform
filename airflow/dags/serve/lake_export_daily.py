"""
### Export gold to the parquet lake (daily, after finance publishes)

Writes `data/lake/gold/<table>/dt=<YYYY-MM-DD>/part-0.parquet` through `ObjectStoragePath`, so
the same code writes to S3 or MinIO by changing `LAKE_ROOT`. The snapshots are for tools outside
the platform (DuckDB, Spark, notebooks); each day's folder is overwritten on re-run (idempotent).
"""

from __future__ import annotations

import os
from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.assets import GOLD_FINANCE, LAKE_GOLD
from ecom.defaults import START, default_args

LAKE_ROOT = os.environ.get("LAKE_ROOT", "file:///opt/airflow/data/lake/gold")
TABLES = ["fact_order_line", "fact_payment", "fact_shipment", "fact_return_line", "fact_review",
          "finance_daily", "customer_rfm", "dim_customer", "dim_product", "dim_seller", "dim_courier", "dim_date"]

with DAG(
    dag_id="lake_export_daily",
    schedule=[GOLD_FINANCE],
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=1, execution_timeout=timedelta(minutes=20)),
    tags=["serve", "lake"],
    doc_md=__doc__,
) as dag:

    @task(pool="clickhouse_heavy", map_index_template="{{ table_name }}")
    def export(table: str, ds=None) -> dict:
        import pyarrow.parquet as pq
        from airflow.sdk import ObjectStoragePath, get_current_context

        from ecom.hooks.clickhouse import ClickHouseHook

        get_current_context()["table_name"] = table
        arrow = ClickHouseHook().get_client().query_arrow(f"SELECT * FROM gold.{table}")
        target = ObjectStoragePath(f"{LAKE_ROOT}/{table}/dt={ds}/part-0.parquet")
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("wb") as fh:
            pq.write_table(arrow, fh, compression="zstd")
        return {"table": table, "rows": arrow.num_rows, "path": str(target)}

    @task(outlets=[LAKE_GOLD])
    def done(results: list[dict]) -> dict:
        results = list(results)
        return {"tables": len(results), "rows": sum(r["rows"] for r in results)}

    done(export.expand(table=TABLES))
