"""ClickHouse over HTTP (clickhouse-connect). Connection `clickhouse_default`."""

from __future__ import annotations

from typing import Any

from airflow.sdk.bases.hook import BaseHook


class ClickHouseHook(BaseHook):
    conn_name_attr = "clickhouse_conn_id"
    default_conn_name = "clickhouse_default"
    conn_type = "generic"
    hook_name = "ClickHouse"

    def __init__(self, clickhouse_conn_id: str = default_conn_name) -> None:
        super().__init__()
        self.clickhouse_conn_id = clickhouse_conn_id

    def get_client(self):
        import clickhouse_connect

        conn = self.get_connection(self.clickhouse_conn_id)
        return clickhouse_connect.get_client(
            host=conn.host, port=conn.port or 8123, username=conn.login or "default",
            password=conn.password or "", database=conn.schema or "default",
        )

    def rows(self, sql: str, parameters: dict[str, Any] | None = None) -> list[tuple]:
        return self.get_client().query(sql, parameters=parameters).result_rows

    def command(self, sql: str) -> None:
        self.get_client().command(sql)
