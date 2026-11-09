"""Scenarios change how the simulated store behaves, so dashboards, alerts and data-quality rules
can be exercised on demand. Airflow's `run_scenario` DAG sends them on `control.simulator.v1`.

Control message (JSON):
    {"command": "scenario", "scenario": "bkash_outage", "duration_minutes": 30}
    {"command": "pause"}   {"command": "resume"}
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field, replace
from types import MappingProxyType
from typing import Any

log = logging.getLogger(__name__)

BASE_PAYMENT_SUCCESS = MappingProxyType({"bkash": 0.93, "nagad": 0.92, "rocket": 0.90, "card": 0.88, "cod": 1.0})

# Always-on background noise, like any real store has. Rates are per opportunity
# (per order, per payment, per refund ...). `dq_chaos` multiplies them.
BACKGROUND_CHAOS = MappingProxyType({
    "DQ-001": 0.002,  # duplicate order submit
    "DQ-002": 0.002,  # duplicate payment capture
    "DQ-003": 0.002,  # lost gateway callback (missing transaction)
    "DQ-004": 0.001,  # confirmed and delivered without a captured payment
    "DQ-005": 0.010,  # COD cash never remitted by the courier
    "DQ-006": 0.020,  # paid order cancelled, never refunded
    "DQ-008": 0.002,  # order subtotal disagrees with its lines
    "DQ-010": 0.010,  # refund larger than the payment
    "DQ-011": 0.002,  # delivered before it was shipped
    "E2": 0.003,  # captured in the store, never settled by the gateway
})


@dataclass(frozen=True)
class Scenario:
    name: str = "normal"
    order_rate_multiplier: float = 1.0
    discount_boost_pct: float = 0.0
    payment_success_override: dict[str, float] = field(default_factory=dict)
    courier_delay_factor: dict[str, float] = field(default_factory=dict)
    chaos_multiplier: float = 1.0

    def payment_success(self, method: str) -> float:
        return self.payment_success_override.get(method, BASE_PAYMENT_SUCCESS[method])

    def chaos_rate(self, rule: str) -> float:
        return BACKGROUND_CHAOS.get(rule, 0.0) * self.chaos_multiplier

    def courier_factor(self, courier: str) -> float:
        return self.courier_delay_factor.get(courier, 1.0)


PRESETS: dict[str, Scenario] = {
    "normal": Scenario(),
    "campaign_11_11": Scenario(name="campaign_11_11", order_rate_multiplier=10.0, discount_boost_pct=15.0),
    "bkash_outage": Scenario(name="bkash_outage", payment_success_override={"bkash": 0.25}),
    "courier_delay": Scenario(name="courier_delay", courier_delay_factor={"DeshDrop": 3.0, "Megh Courier": 2.0}),
    "dq_chaos": Scenario(name="dq_chaos", chaos_multiplier=10.0),
    "quiet": Scenario(name="quiet", chaos_multiplier=0.0),
}


class ScenarioManager:
    """Holds the active scenario; it falls back to `normal` when its duration ends."""

    def __init__(self, base: Scenario | None = None) -> None:
        self.base = base or PRESETS["normal"]
        self.active = self.base
        self.expires_at: float | None = None
        self.paused = False

    def current(self) -> Scenario:
        if self.expires_at is not None and time.monotonic() >= self.expires_at:
            log.info("scenario %s ended, back to %s", self.active.name, self.base.name)
            self.active, self.expires_at = self.base, None
        return self.active

    def apply(self, message: dict[str, Any]) -> None:
        command = message.get("command", "scenario")
        if command == "pause":
            self.paused = True
        elif command == "resume":
            self.paused = False
        elif command == "scenario":
            name = str(message.get("scenario", "normal"))
            if name not in PRESETS:
                log.warning("unknown scenario %r ignored", name)
                return
            scenario = PRESETS[name]
            if "chaos_multiplier" in message:
                scenario = replace(scenario, chaos_multiplier=float(message["chaos_multiplier"]))
            minutes = float(message.get("duration_minutes", 30))
            self.active = scenario
            self.expires_at = None if name == "normal" else time.monotonic() + minutes * 60
            log.info("scenario %s active for %.0f min", name, minutes)
        else:
            log.warning("unknown command %r ignored", command)


class ControlListener:
    """Non-blocking reader of the control topic. Kafka being down never stops the store."""

    def __init__(self, bootstrap: str, topic: str) -> None:
        self.topic = topic
        self.bootstrap = bootstrap
        self._consumer = None

    def _ensure(self):
        if self._consumer is None:
            from confluent_kafka import Consumer

            self._consumer = Consumer({
                "bootstrap.servers": self.bootstrap,
                "group.id": "storefront-control",
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            })
            self._consumer.subscribe([self.topic])
        return self._consumer

    def poll(self) -> list[dict[str, Any]]:
        try:
            consumer = self._ensure()
            messages = consumer.consume(num_messages=10, timeout=0)
        except Exception as exc:  # noqa: BLE001 - control channel is best effort
            log.debug("control topic unavailable: %s", exc)
            return []
        out = []
        for msg in messages:
            if msg.error():
                continue
            try:
                out.append(json.loads(msg.value()))
            except (TypeError, ValueError):
                log.warning("bad control message ignored: %r", msg.value())
        return out

    def close(self) -> None:
        if self._consumer is not None:
            self._consumer.close()
