"""Generate a 50k-order relational e-commerce dataset and load it into SQL Server.

Builds the data in memory and inserts it directly into the `ecom_airflow`
database in ONE transaction (drop + create + all inserts roll back together if
any table fails). No parquet intermediate.

Orchestration only — logic lives in services/orders_generator.py.
Trigger it manually from the UI.
"""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG, task

from services.orders_generator import OrdersDataGenerator


with DAG(
    dag_id="generate_ecom_orders",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ecommerce", "data-generation", "example"],
) as dag:

    @task
    def generate_and_load(n_orders: int = 50000) -> dict:
        print("=" * 60)
        print(f"▶ generate_ecom_orders | generating {n_orders:,} orders -> SQL Server")
        print("=" * 60)
        result = OrdersDataGenerator.generate_and_load(n_orders)
        print("-" * 60)
        print(f"✔ DONE | database = {result['database']}")
        for table, n in result["row_counts"].items():
            print(f"    {table:<16} {n:>9,} rows")
        print(f"  primary keys = {result['primary_keys']}, foreign keys = {result['foreign_keys']}")
        print("=" * 60)
        return result

    generate_and_load()
