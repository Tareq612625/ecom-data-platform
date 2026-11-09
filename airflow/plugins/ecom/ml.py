"""Run `python -m ecom_ml <command>` in the ML image (LightGBM, MLForecast, MLflow).

ML libraries stay out of the Airflow image; training gets its own container (Docker, or a pod
on Kubernetes; see ecom.containers) and its own memory.
"""

from __future__ import annotations

import os
from typing import Any

from ecom.containers import container_task


def ml_task(task_id: str, command: str, **kwargs: Any):
    kwargs.setdefault("pool", "ml_training")
    return container_task(
        task_id,
        image=os.environ.get("ECOM_ML_IMAGE", "ecom-ml:1.0"),
        module="ecom_ml",
        command=command,
        env={
            "CLICKHOUSE_HOST": "clickhouse",
            "CLICKHOUSE_PORT": "8123",
            "CLICKHOUSE_USER": "airflow",
            "MLFLOW_TRACKING_URI": os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"),
        },
        secret_env={"CLICKHOUSE_PASSWORD": "CLICKHOUSE_AIRFLOW_PASSWORD"},
        memory="3Gi",
        **kwargs,
    )


def last_json(raw: Any) -> dict[str, Any]:
    """The ML container prints its result as JSON on its last line (pushed to XCom)."""
    import json

    if isinstance(raw, dict):
        return raw
    if isinstance(raw, bytes):
        raw = raw.decode()
    try:
        return json.loads(str(raw).strip().splitlines()[-1])
    except (ValueError, IndexError):
        return {"raw": str(raw)[:500]}
