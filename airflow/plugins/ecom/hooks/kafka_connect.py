"""Kafka Connect REST API. Offset reset uses KIP-875 endpoints (Kafka 3.6+)."""

from __future__ import annotations

import time
from functools import cached_property
from typing import Any

from airflow.sdk.bases.hook import BaseHook


class KafkaConnectHook(BaseHook):
    conn_name_attr = "kafka_connect_conn_id"
    default_conn_name = "kafka_connect"
    conn_type = "http"
    hook_name = "Kafka Connect"

    def __init__(self, kafka_connect_conn_id: str = default_conn_name) -> None:
        super().__init__()
        self.kafka_connect_conn_id = kafka_connect_conn_id

    @cached_property
    def base_url(self) -> str:
        conn = self.get_connection(self.kafka_connect_conn_id)
        return f"{conn.schema or 'http'}://{conn.host}:{conn.port or 8083}"

    def _call(self, method: str, path: str, *, ok: tuple[int, ...] = (200, 201, 202, 204), **kwargs: Any):
        import requests

        resp = requests.request(method, f"{self.base_url}{path}", timeout=30, **kwargs)
        if resp.status_code not in ok:
            raise RuntimeError(f"Kafka Connect {method} {path} -> {resp.status_code}: {resp.text[:500]}")
        return resp

    def connectors(self) -> list[str]:
        return self._call("GET", "/connectors").json()

    def exists(self, name: str) -> bool:
        return self._call("GET", f"/connectors/{name}", ok=(200, 404)).status_code == 200

    def status(self, name: str) -> dict[str, Any] | None:
        resp = self._call("GET", f"/connectors/{name}/status", ok=(200, 404))
        return resp.json() if resp.status_code == 200 else None

    def put_config(self, name: str, config: dict[str, str]) -> dict[str, Any]:
        return self._call("PUT", f"/connectors/{name}/config", json=config).json()

    def restart_failed(self, name: str) -> None:
        self._call("POST", f"/connectors/{name}/restart?includeTasks=true&onlyFailed=true")

    def remove_with_offsets(self, name: str, timeout_s: int = 120) -> None:
        """Stop the connector, wipe its stored offsets, delete it (a fresh snapshot follows)."""
        if not self.exists(name):
            return
        self._call("PUT", f"/connectors/{name}/stop")
        deadline = time.monotonic() + timeout_s
        while (self.status(name) or {}).get("connector", {}).get("state") != "STOPPED":
            if time.monotonic() > deadline:
                raise TimeoutError(f"connector {name} did not stop")
            time.sleep(2)
        self._call("DELETE", f"/connectors/{name}/offsets")
        self._call("DELETE", f"/connectors/{name}")

    @staticmethod
    def failing(status: dict[str, Any]) -> list[str]:
        """Names of failed parts of a connector status: 'connector' and/or 'task-<id>'."""
        bad = ["connector"] if status["connector"]["state"] == "FAILED" else []
        bad += [f"task-{t['id']}" for t in status.get("tasks", []) if t["state"] == "FAILED"]
        return bad
