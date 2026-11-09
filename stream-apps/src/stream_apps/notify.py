"""Where alerts go. Without TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID nothing leaves the machine."""

from __future__ import annotations

import logging
import os

log = logging.getLogger("stream_apps.notify")


def send(text: str, kind: str = "alert") -> None:
    token, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat:
        log.warning("[%s] %s", kind, text)
        return
    import requests

    try:
        requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                      json={"chat_id": chat, "text": text[:4000]}, timeout=10)
    except requests.RequestException as exc:
        log.error("telegram send failed: %s", exc)
