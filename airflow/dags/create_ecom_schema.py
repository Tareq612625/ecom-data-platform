"""Create the ecom_airflow relational schema (tables only, no data).

Runs dags/sql/schema.sql, which guards every CREATE TABLE with an existence
check — so this is idempotent: tables that already exist are left untouched,
only missing ones are created.

Orchestration only — logic lives in services/orders_generator.py
(OrdersDataGenerator.create_schema). Trigger it manually from the UI.
"""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG, task

from services.orders_generator import OrdersDataGenerator


with DAG(
    dag_id="create_ecom_schema",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ecommerce", "schema", "ddl"],
) as dag:

    @task
    def create_schema() -> dict:
        print("=" * 60)
        print("▶ create_ecom_schema | ensuring tables exist (IF NOT EXISTS)")
        print("=" * 60)
        result = OrdersDataGenerator.create_schema()
        print("-" * 60)
        print(f"✔ DONE | database = {result['database']}")
        print(f"    created          : {result['created'] or '(none)'}")
        print(f"    already existed  : {result['already_existed'] or '(none)'}")
        print("=" * 60)
        return result

    create_schema()
