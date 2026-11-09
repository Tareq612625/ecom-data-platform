"""Small helpers for Kafka, Kafka Connect configs and ClickHouse resets."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

SOURCE_CONNECTOR = "debezium-sqlserver-ecom"
CDC_TOPIC_PREFIX = "cdc.ecom_oltp."
SCHEMA_HISTORY_TOPIC = "_schema-history.ecom"
CONTROL_TOPIC = "control.simulator.v1"


def json_message(key: str, value: dict[str, Any]) -> list[tuple[str, str]]:
    """producer_function for ProduceToTopicOperator: one JSON message."""
    return [(key, json.dumps(value))]


def source_connector_config(name: str = SOURCE_CONNECTOR) -> dict[str, str]:
    """Debezium config from kafka/connectors/sources/<name>.json with the PII salt filled in."""
    path = Path(os.environ.get("ECOM_CONNECTORS_DIR", "/opt/airflow/connectors")) / "sources" / f"{name}.json"
    salt = os.environ.get("PII_HASH_SALT", "")
    if len(salt) < 16:
        raise ValueError("PII_HASH_SALT must be set (16+ characters) in .env")
    raw: dict[str, str] = json.loads(path.read_text(encoding="utf-8"))
    return {key.replace("__PII_HASH_SALT__", salt): value for key, value in raw.items()}


def kafka_admin():
    """confluent-kafka AdminClient built from the `kafka_default` connection."""
    from airflow.sdk.bases.hook import BaseHook
    from confluent_kafka.admin import AdminClient

    extra = BaseHook.get_connection("kafka_default").extra_dejson
    return AdminClient({"bootstrap.servers": extra["bootstrap.servers"]})


DLQ_TOPICS = ("dlq.clickhouse-sink", "dlq.stream-apps")


def dlq_depth(topics: tuple[str, ...] = DLQ_TOPICS) -> dict[str, int]:
    """Messages currently held in each dead-letter topic (high minus low watermark)."""
    from airflow.sdk.bases.hook import BaseHook
    from confluent_kafka import Consumer, TopicPartition

    extra = BaseHook.get_connection("kafka_default").extra_dejson
    consumer = Consumer({"bootstrap.servers": extra["bootstrap.servers"], "group.id": "airflow-dlq-probe",
                         "enable.auto.commit": False})
    try:
        depth = {}
        metadata = consumer.list_topics(timeout=15).topics
        for topic in topics:
            if topic not in metadata:
                continue
            total = 0
            for partition in metadata[topic].partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
                total += max(0, high - low)
            depth[topic] = total
        return depth
    finally:
        consumer.close()


def delete_topics(prefix: str, extra: tuple[str, ...] = ()) -> list[str]:
    admin = kafka_admin()
    topics = [t for t in admin.list_topics(timeout=15).topics if t.startswith(prefix) or t in extra]
    if topics:
        for future in admin.delete_topics(topics, operation_timeout=30).values():
            future.result()
    return sorted(topics)
