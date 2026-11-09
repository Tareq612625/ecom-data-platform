"""Run `python -m storefront <command>` in its own container (Docker, or a pod on Kubernetes).

The storefront image carries its own dependencies, so the Airflow image stays small and the
two can be upgraded separately. See ecom.containers for how the runtime is chosen.
"""

from __future__ import annotations

import os
from typing import Any

from ecom.containers import container_task

# env var in the container -> key in .env / the Kubernetes secret
SECRET_ENV = {
    name: name
    for name in (
        "MSSQL_SA_PASSWORD",
        "OLTP_STOREFRONT_PASSWORD",
        "OLTP_DEBEZIUM_PASSWORD",
        "OLTP_ETL_READ_PASSWORD",
        "OLTP_REVERSE_ETL_PASSWORD",
    )
}


def storefront_task(task_id: str, command: str, **kwargs: Any):
    return container_task(
        task_id,
        image=os.environ.get("ECOM_STOREFRONT_IMAGE", "ecom-storefront:1.0"),
        module="storefront",
        command=command,
        env={"OLTP_HOST": "sqlserver", "OLTP_PORT": "1433", "OLTP_DATABASE": "ecom_oltp"},
        secret_env=SECRET_ENV,
        memory="1Gi",
        **kwargs,
    )
