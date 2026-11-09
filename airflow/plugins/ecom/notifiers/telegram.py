"""Telegram notifier. Without TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID it only logs the message,
so nothing is sent anywhere until you configure a bot."""

from __future__ import annotations

import logging
import os

from airflow.sdk import BaseNotifier

log = logging.getLogger(__name__)

DEFAULT_MESSAGE = (
    "❌ {{ dag.dag_id }}.{{ ti.task_id }} failed\n"
    "run: {{ run_id }}\ntry: {{ ti.try_number }}\n{{ exception | string | truncate(300) }}"
)


class TelegramNotifier(BaseNotifier):
    template_fields = ("message",)

    def __init__(self, message: str = DEFAULT_MESSAGE) -> None:
        super().__init__()
        self.message = message

    def notify(self, context) -> None:
        token, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
        if not token or not chat:
            log.warning("[notification] %s", self.message)
            return
        import requests

        resp = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                             json={"chat_id": chat, "text": self.message[:4000]}, timeout=10)
        if not resp.ok:
            log.error("Telegram notification failed: %s %s", resp.status_code, resp.text[:200])
