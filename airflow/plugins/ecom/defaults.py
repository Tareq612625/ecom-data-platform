"""Defaults every platform DAG uses (docs/04-airflow.md §5)."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pendulum

OWNER = "data-platform"
TZ = "Asia/Dhaka"
START = pendulum.datetime(2026, 11, 1, tz=TZ)


def default_args(**overrides: Any) -> dict[str, Any]:
    from ecom.notifiers.telegram import TelegramNotifier

    args: dict[str, Any] = {
        "owner": OWNER,
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=30),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": TelegramNotifier(),
    }
    args.update(overrides)
    return args
