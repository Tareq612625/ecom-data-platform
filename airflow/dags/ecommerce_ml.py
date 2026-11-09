"""Mini end-to-end experiment: e-commerce data -> warehouse -> ML model.

This file is just the orchestration layer. The actual logic lives in
`services/ecommerce_pipeline.py` (the EcommercePipeline class); here we only
wrap each step as an Airflow task and chain them.

Flow:
  generate_data -> build_warehouse -> train_model

Trigger it manually from the UI.
"""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG, task

from services.ecommerce_pipeline import EcommercePipeline


with DAG(
    dag_id="ecommerce_ml",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ecommerce", "ml", "example"],
) as dag:

    @task
    def generate_data(n_orders: int = 5000) -> str:
        return EcommercePipeline.generate_data(n_orders)

    @task
    def build_warehouse(raw_path: str) -> dict:
        return EcommercePipeline.build_warehouse(raw_path)

    @task
    def train_model(build_info: dict) -> dict:
        return EcommercePipeline.train_model(build_info)

    train_model(build_warehouse(generate_data()))
