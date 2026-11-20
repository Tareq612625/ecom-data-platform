"""
### Load partner files: gateway settlements and courier remittances

Every 30 minutes, loads new CSV files from `data/landing/{settlements,remittances}/<partner>/`
into `ext.*` (one mapped task per batch of 50 files, one insert per table; already-loaded files
are skipped, so re-runs are safe).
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
    def find_new_files() -> list[list[dict]]:
        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.recon import batches, new_files

        return batches(new_files(ClickHouseHook().get_client()))

    @task(map_index_template="{{ batch_label }}")
    def load(batch: list[dict]) -> dict:
        from pathlib import Path

        from airflow.sdk import get_current_context

        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.recon import load_files

        names = [f"{Path(f['path']).parent.name}/{Path(f['path']).name}" for f in batch]
        get_current_context()["batch_label"] = f"{len(batch)} files: {names[0]} .. {names[-1]}"
        return {"files": len(batch), "rows": load_files(ClickHouseHook().get_client(), batch)}

    @task(outlets=[EXT_SETTLEMENTS, EXT_REMITTANCES])
    def publish(loaded: list[dict]) -> dict:
        loaded = list(loaded)
        return {"files": sum(b["files"] for b in loaded), "rows": sum(b["rows"] for b in loaded)}

    publish(load.expand(batch=find_new_files()))
