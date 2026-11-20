"""Shared wiring for every stream app: settings, Quix application, topics, metrics."""

from __future__ import annotations

import datetime as dt
import logging
import os
from decimal import Decimal
from typing import Any

log = logging.getLogger("stream_apps")

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
SCHEMA_REGISTRY = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
STATE_DIR = os.environ.get("STATE_DIR", "/state")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "8000"))
CDC_PREFIX = "cdc.ecom_oltp.dbo."
COMMIT_INTERVAL = float(os.environ.get("COMMIT_INTERVAL_SECONDS", "10"))

_metrics: dict[str, Any] = {}


def setup(app_name: str) -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format=f"%(asctime)s %(levelname)s {app_name}: %(message)s")
    from prometheus_client import Counter, start_http_server

    _metrics["errors"] = Counter("stream_app_processing_errors_total", "Records skipped after an error", ["app"])
    _metrics["emitted"] = Counter("stream_app_emitted_total", "Records written to output topics", ["app", "topic"])
    start_http_server(METRICS_PORT)


def make_app(name: str, offset_reset: str = "earliest"):
    """Quix application: one consumer group per app, exactly-once state and outputs."""
    from quixstreams import Application

    def skip_bad_record(exc: Exception, row: Any, logger: logging.Logger) -> bool:
        if "errors" in _metrics:
            _metrics["errors"].labels(name).inc()
        logger.error("skipping record after %s: %s", type(exc).__name__, exc)
        return True

    return Application(
        broker_address=KAFKA,
        consumer_group=f"stream-apps.{name}",
        auto_offset_reset=offset_reset,
        processing_guarantee="exactly-once",
        state_dir=f"{STATE_DIR}/{name}",
        on_processing_error=skip_bad_record,
        # every checkpoint is a Kafka transaction; 10 s halves the commit load of seven apps
        commit_interval=COMMIT_INTERVAL,
        # A laptop under memory pressure stalls the broker for ~45 s at a time. With the librdkafka
        # defaults (45 s session, 60 s transaction) every stall fenced the producer and crashed the
        # app (5-11 restarts a day each); these ride a stall out instead.
        consumer_extra_config={"session.timeout.ms": 120_000, "heartbeat.interval.ms": 10_000},
        producer_extra_config={"transaction.timeout.ms": 180_000},
    )


def _avro():
    from quixstreams.models.serializers.avro import AvroDeserializer
    from quixstreams.models.serializers.schema_registry import SchemaRegistryClientConfig

    return AvroDeserializer(schema_registry_client_config=SchemaRegistryClientConfig(url=SCHEMA_REGISTRY))


def cdc_topic(app, table: str):
    """A Debezium topic: flattened Avro rows with __op / __source_ts_ms / __deleted fields."""
    return app.topic(f"{CDC_PREFIX}{table}", value_deserializer=_avro())


def avro_topic(app, name: str):
    return app.topic(name, value_deserializer=_avro())


def json_topic(app, name: str):
    return app.topic(name, value_serializer="json", value_deserializer="json", key_serializer="str")


def counted(app_name: str, topic_name: str):
    """Pass-through that counts records on their way to an output topic."""
    def _count(value: Any) -> Any:
        if "emitted" in _metrics:
            _metrics["emitted"].labels(app_name, topic_name).inc()
        return value
    return _count


def plain(row: dict[str, Any]) -> dict[str, Any]:
    """JSON-safe copy: Decimal -> float, datetime -> epoch ms (needed before repartitioning)."""
    out: dict[str, Any] = {}
    for key, value in row.items():
        if isinstance(value, Decimal):
            out[key] = float(value)
        elif isinstance(value, dt.datetime):
            moment = value if value.tzinfo else value.replace(tzinfo=dt.UTC)
            out[key] = int(moment.timestamp() * 1000)
        elif isinstance(value, dt.date):
            out[key] = value.isoformat()
        else:
            out[key] = value
    return out


def op_in(*ops: str):
    """Filter on the Debezium operation: c create, u update, d delete, r snapshot read."""
    return lambda row: row.get("__op") in ops
