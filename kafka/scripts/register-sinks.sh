#!/bin/bash
# One-shot: register (or update) every sink connector in /connectors/sinks/*.json.
# PUT /connectors/<name>/config is idempotent. Source connectors are registered by Airflow
# (seed_ecom_history) because they need CDC to be enabled first.
set -euo pipefail
CONNECT_URL="${CONNECT_URL:-http://connect:8083}"

for _ in $(seq 1 60); do
  curl -fsS "$CONNECT_URL/connectors" >/dev/null 2>&1 && break
  echo "waiting for Kafka Connect ..."; sleep 5
done

for file in /connectors/sinks/*.json; do
  name="$(basename "$file" .json)"
  curl -fsS -X PUT -H "Content-Type: application/json" --data @"$file" \
    "$CONNECT_URL/connectors/$name/config" >/dev/null
  echo "registered sink: $name"
done
