#!/bin/bash
# Least-privilege users (docs/07-operations.md §3). Passwords come from the container environment.
set -euo pipefail

clickhouse client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery <<EOSQL
CREATE USER IF NOT EXISTS ingest    IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_INGEST_PASSWORD}';
CREATE USER IF NOT EXISTS airflow   IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_AIRFLOW_PASSWORD}';
CREATE USER IF NOT EXISTS transform IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_TRANSFORM_PASSWORD}';
CREATE USER IF NOT EXISTS bi        IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_BI_PASSWORD}';

-- Kafka Connect sink: writes bronze; inserts fire the silver materialized views
GRANT SELECT, INSERT, SHOW TABLES, SHOW COLUMNS ON bronze.* TO ingest;
GRANT SELECT, INSERT ON silver.* TO ingest;

-- Airflow: reads everything, owns dq / ext / ml, may truncate bronze+silver on a full reseed
GRANT SELECT ON *.* TO airflow;
GRANT INSERT, ALTER, CREATE TABLE, DROP TABLE, TRUNCATE, OPTIMIZE ON dq.* TO airflow;
GRANT INSERT, ALTER, CREATE TABLE, DROP TABLE, TRUNCATE, OPTIMIZE ON ext.* TO airflow;
GRANT INSERT, ALTER, CREATE TABLE, DROP TABLE, TRUNCATE, OPTIMIZE ON ml.* TO airflow;
GRANT TRUNCATE, OPTIMIZE ON bronze.* TO airflow;
GRANT TRUNCATE, OPTIMIZE ON silver.* TO airflow;

-- dbt: reads bronze/silver/ext/dq/ml, builds staging and gold (WAP: gold_staging, then EXCHANGE)
GRANT SELECT ON bronze.* TO transform;
GRANT SELECT ON silver.* TO transform;
GRANT SELECT ON ext.* TO transform;
GRANT SELECT ON dq.* TO transform;
GRANT SELECT ON ml.* TO transform;
GRANT ALL ON staging.* TO transform;
GRANT ALL ON gold.* TO transform;
GRANT ALL ON gold_staging.* TO transform;

-- Airflow publishes WAP tables (EXCHANGE needs rights on both databases)
GRANT ALL ON gold.* TO airflow;
GRANT ALL ON gold_staging.* TO airflow;

-- Superset: read-only on business layers
GRANT SELECT ON gold.* TO bi;
GRANT SELECT ON silver.* TO bi;
GRANT SELECT ON staging.* TO bi;
GRANT SELECT ON dq.* TO bi;
GRANT SELECT ON ml.* TO bi;
GRANT SELECT ON bronze.* TO bi;
EOSQL
echo "ClickHouse users ready"
