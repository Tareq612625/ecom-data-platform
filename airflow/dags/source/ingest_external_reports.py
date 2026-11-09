"""
### Load partner files: gateway settlements and courier remittances

Every 30 minutes, loads new CSV files from `data/landing/{settlements,remittances}/<partner>/`
into `ext.*` (one mapped task per file; already-loaded files are skipped, so re-runs are safe).
Publishes the assets that start the reconciliation DAGs.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.assets import EXT_REMITTANCES, EXT_SETTLEMENTS
from ecom.defaults import START, default_args

with DAG(
    dag_id="ingest_external_reports",
    schedule="*/30 * * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(execution_timeout=timedelta(minutes=10)),
    tags=["source", "partners"],
    doc_md=__doc__,
) as dag:

    @task.short_circuit
    def find_new_files() -> list[dict]:
        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.recon import new_files

        return new_files(ClickHouseHook().get_client())

    @task(map_index_template="{{ file_name }}")
    def load(file: dict) -> dict:
        from pathlib import Path

        from airflow.sdk import get_current_context

        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.recon import load_file

        get_current_context()["file_name"] = Path(file["path"]).name
        rows = load_file(ClickHouseHook().get_client(), file["path"], file["kind"])
        return {**file, "rows": rows}

    @task(outlets=[EXT_SETTLEMENTS, EXT_REMITTANCES])
    def publish(loaded: list[dict]) -> dict:
        loaded = list(loaded)
        return {"files": len(loaded), "rows": sum(f["rows"] for f in loaded)}

    publish(load.expand(file=find_new_files()))
