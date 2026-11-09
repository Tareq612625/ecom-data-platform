"""ClickHouse access for training jobs (credentials from the container environment)."""

from __future__ import annotations

import os


def clickhouse():
    import clickhouse_connect

    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        username=os.environ.get("CLICKHOUSE_USER", "airflow"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )
