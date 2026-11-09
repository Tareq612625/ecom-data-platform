"""Build the reporting star schema from the relational ecom_airflow data.

Reads the normalized tables from SQL Server, transforms them into a star schema
(dim_date, dim_customer, dim_item, fact_sales) and writes them as parquet under
data/star_schema/ — the analytical layer for reporting.

Run generate_ecom_orders first (so the source tables exist), then this DAG.

Orchestration only — logic lives in services/star_schema.py.
"""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG, task

from services.star_schema import StarSchemaBuilder


with DAG(
    dag_id="build_ecom_star_schema",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ecommerce", "star-schema", "analytics"],
) as dag:

    @task
    def build_star_schema() -> dict:
        print("=" * 60)
        print("▶ build_ecom_star_schema | SQL Server -> star schema (parquet)")
        print("=" * 60)
        result = StarSchemaBuilder.build()
        print("-" * 60)
        print(f"✔ DONE | output -> {result['out_dir']}")
        for dim, n in result["dim_row_counts"].items():
            print(f"    {dim:<16} {n:>9,} rows (full refresh)")
        print(f"    new fact rows  {result['new_fact_rows']:>9,}")
        print(f"    watermark now  {result['watermark']:>9,} (last order_id processed)")
        print("=" * 60)
        return result

    build_star_schema()
