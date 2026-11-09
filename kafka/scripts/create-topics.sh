#!/bin/sh
# One-shot: create the non-CDC topics (auto-create is off on the broker).
# CDC topics are created by Debezium itself through Kafka Connect's topic-creation rules.
set -eu
BOOTSTRAP="${BOOTSTRAP:-kafka:9092}"
TOPICS=/opt/kafka/bin/kafka-topics.sh
DAY=86400000

create() {  # name partitions retention_ms cleanup
  "$TOPICS" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$1" \
    --partitions "$2" --replication-factor 1 \
    --config "cleanup.policy=$4" --config "retention.ms=$3" >/dev/null
  echo "topic ready: $1 ($2 partitions, $4)"
}

create events.web.v1                  3 $((3 * DAY))  delete
create control.simulator.v1           1 $((7 * DAY))  delete
create enriched.order_risk.v1         3 $((7 * DAY))  delete
create enriched.review_sentiment.v1   1 $((7 * DAY))  delete
create enriched.trending_products.v1  1 $((3 * DAY))  delete
create dq.violations.v1               1 $((30 * DAY)) delete
create alerts.v1                      1 $((14 * DAY)) delete
create ml.model_updates.v1            1 -1            compact
create dlq.clickhouse-sink            1 $((14 * DAY)) delete
create dlq.stream-apps                1 $((14 * DAY)) delete
