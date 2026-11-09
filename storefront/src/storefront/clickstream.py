"""Browsing events → Kafka `events.web.v1` (Avro, key = session_id).

Behaviour data never touches the store database. If Kafka or the Schema Registry is down the
events are dropped with a warning: the store itself must keep selling.
"""

from __future__ import annotations

import logging
import random
import time
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from storefront import reference as ref
from storefront.config import Settings
from storefront.engine import OrderCtx, World

log = logging.getLogger(__name__)

DEVICES = ("android", "ios", "desktop", "mobile-web")
UTM = (None, None, None, "facebook", "google", "tiktok", "email")


class Clickstream:
    def __init__(self, settings: Settings, world: World, rng: random.Random) -> None:
        self.settings = settings
        self.world = world
        self.rng = rng
        self._producer = None
        self._last_warning = 0.0
        self.sent = 0

    def _ensure_producer(self):
        if self._producer is None:
            from confluent_kafka import SerializingProducer
            from confluent_kafka.schema_registry import SchemaRegistryClient
            from confluent_kafka.schema_registry.avro import AvroSerializer
            from confluent_kafka.serialization import StringSerializer

            schema = (Path(self.settings.schema_dir) / "events.web.v1.avsc").read_text(encoding="utf-8")
            registry = SchemaRegistryClient({"url": self.settings.schema_registry_url})
            self._producer = SerializingProducer({
                "bootstrap.servers": self.settings.kafka_bootstrap,
                "key.serializer": StringSerializer("utf_8"),
                "value.serializer": AvroSerializer(registry, schema),
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 50,
                "compression.type": "zstd",
            })
        return self._producer

    def _warn(self, exc: Exception) -> None:
        if time.monotonic() - self._last_warning > 60:
            log.warning("clickstream unavailable, dropping events: %s", exc)
            self._last_warning = time.monotonic()

    def _send(self, events: list[dict[str, Any]]) -> None:
        try:
            producer = self._ensure_producer()
            for event in events:
                producer.produce(self.settings.web_events_topic, key=event["session_id"], value=event)
            producer.poll(0)
            self.sent += len(events)
        except Exception as exc:  # noqa: BLE001 - behaviour data is best effort
            self._producer = None
            self._warn(exc)

    def flush(self) -> None:
        if self._producer is not None:
            self._producer.flush(5)

    # ------------------------------------------------------------------ sessions
    def _session(self, customer_id: int | None, division: str | None) -> dict[str, Any]:
        return {
            "session_id": uuid.UUID(int=self.rng.getrandbits(128)).hex,
            "anonymous_id": uuid.UUID(int=self.rng.getrandbits(128)).hex[:16],
            "customer_id": customer_id,
            "channel": self.rng.choices(("app", "web"), (0.65, 0.35))[0],
            "device": self.rng.choice(DEVICES),
            "utm_source": self.rng.choice(UTM),
            "utm_campaign": None,
            "division": division,
        }

    def _event(self, session: dict[str, Any], kind: str, at: datetime, sku=None, query: str | None = None) -> dict:
        return {
            **session,
            "event_id": uuid.UUID(int=self.rng.getrandbits(128)).hex,
            "event_type": kind,
            "event_time": at.replace(tzinfo=UTC),
            "sku_id": sku.sku_id if sku else None,
            "product_id": sku.product_id if sku else None,
            "price": Decimal(sku.list_price).quantize(Decimal("0.01")) if sku else None,
            "search_query": query,
        }

    def for_order(self, ctx: OrderCtx, now: datetime) -> None:
        """The browsing that led to this order, in the minutes before it."""
        session = self._session(ctx.customer_id, ctx.division)
        bought = {line.sku_id for line in ctx.lines}
        skus = [s for s in self.world.skus if s.sku_id in bought]
        t = now - timedelta(minutes=self.rng.uniform(3, 15))
        events = [self._event(session, "session_start", t)]
        if self.rng.random() < 0.5:
            query = self.rng.choice(ref.SEARCH_TERMS)
            events.append(self._event(session, "search", t + timedelta(seconds=20), query=query))
        for sku in self.world.pick_skus(self.rng, self.rng.randint(1, 3)) + skus:
            t += timedelta(seconds=self.rng.uniform(15, 90))
            events.append(self._event(session, "product_view", t, sku))
        for sku in skus:
            t += timedelta(seconds=self.rng.uniform(5, 40))
            events.append(self._event(session, "add_to_cart", t, sku))
        events.append(self._event(session, "checkout_start", min(t + timedelta(seconds=30), now)))
        self._send(events)

    def background(self, now: datetime, sessions: int) -> None:
        """Sessions that don't buy: browsing, carts that get abandoned."""
        events = []
        for _ in range(sessions):
            customer = self.world.pick_customer(now, self.rng) if self.rng.random() < 0.6 else None
            division = self.world.default_address(customer.customer_id).division if customer else \
                self.rng.choices(list(ref.DIVISION_WEIGHTS), list(ref.DIVISION_WEIGHTS.values()))[0]
            session = self._session(customer.customer_id if customer else None, division)
            t = now - timedelta(seconds=self.rng.uniform(0, 30))
            events.append(self._event(session, "session_start", t))
            for sku in self.world.pick_skus(self.rng, self.rng.randint(1, 5)):
                t += timedelta(seconds=self.rng.uniform(5, 40))
                events.append(self._event(session, "product_view", min(t, now), sku))
                roll = self.rng.random()
                if roll < 0.25:
                    events.append(self._event(session, "add_to_cart", min(t, now), sku))
                    if self.rng.random() < 0.3:
                        events.append(self._event(session, "remove_from_cart", min(t, now), sku))
                elif roll < 0.30:
                    events.append(self._event(session, "wishlist_add", min(t, now), sku))
            if self.rng.random() < 0.05:
                events.append(self._event(session, "checkout_start", min(t, now)))
        self._send(events)
