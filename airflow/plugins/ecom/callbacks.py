"""Callbacks referenced by dotted path (Deadline Alerts run them in the triggerer)."""

from __future__ import annotations

import asyncio
import logging
import os

log = logging.getLogger(__name__)


def _send(text: str) -> None:
    token, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat:
        log.warning("[notification] %s", text)
        return
    import requests

    requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                  json={"chat_id": chat, "text": text[:4000]}, timeout=10)


async def deadline_missed(what: str = "a DAG run", **context) -> None:
    """AsyncCallback for DeadlineAlert: the run did not finish in time."""
    dag_id = context.get("dag_id") or (context.get("dag_run") or {}).get("dag_id", "?")
    await asyncio.to_thread(_send, f"⏰ Deadline missed: {what} ({dag_id}) is late.")
