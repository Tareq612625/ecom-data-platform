-- dbt staging layer (views over silver)
CREATE DATABASE IF NOT EXISTS staging COMMENT 'dbt staging and intermediate views';

-- ------------------------------------------------------------------ partner files (Airflow ingest_external_reports)
-- Reloading a file replaces its rows (ReplacingMergeTree on the business key).
CREATE TABLE IF NOT EXISTS ext.gateway_settlements
(
    `gateway` LowCardinality(String),
    `settlement_date` Date,
    `gateway_txn_id` String,
    `order_ref` String,
    `type` LowCardinality(String),
    `amount` Decimal(14, 2),
    `fee` Decimal(14, 2),
    `net_amount` Decimal(14, 2),
    `occurred_at` DateTime64(3),
    `source_file` String,
    `loaded_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY (gateway, gateway_txn_id)
COMMENT 'Daily settlement lines from bKash, Nagad, Rocket and card gateways';

CREATE TABLE IF NOT EXISTS ext.courier_remittances
(
    `courier` LowCardinality(String),
    `remittance_date` Date,
    `tracking_no` String,
    `cod_amount` Decimal(14, 2),
    `remitted_amount` Decimal(14, 2),
    `delivered_at` DateTime64(3),
    `source_file` String,
    `loaded_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY (courier, tracking_no)
COMMENT 'COD cash remitted by couriers';

CREATE TABLE IF NOT EXISTS ext.loaded_files
(
    `path` String,
    `kind` LowCardinality(String),
    `rows` UInt32,
    `loaded_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY path;

-- ------------------------------------------------------------------ data quality (docs/05-data-quality.md)
CREATE TABLE IF NOT EXISTS dq.rule_results
(
    `run_id` String,
    `rule_id` LowCardinality(String),
    `rule_name` String,
    `severity` LowCardinality(String),
    `layer` LowCardinality(String),
    `checked_at` DateTime64(3),
    `violations` UInt32,
    `money_at_risk` Decimal(18, 2),
    `passed` Bool,
    `sample` String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(checked_at)
ORDER BY (rule_id, checked_at)
TTL toDateTime(checked_at) + INTERVAL 180 DAY;

-- one row per finding; the latest version (updated_at) wins
CREATE TABLE IF NOT EXISTS dq.exceptions
(
    `exception_id` String,
    `rule_id` LowCardinality(String),
    `severity` LowCardinality(String),
    `ref` String,
    `order_id` Nullable(Int64),
    `money_at_risk` Decimal(18, 2),
    `detail` String,
    `status` LowCardinality(String),
    `first_seen` DateTime64(3),
    `last_seen` DateTime64(3),
    `resolved_at` Nullable(DateTime64(3)),
    `resolution` Nullable(String),
    `updated_at` DateTime64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY exception_id;

CREATE TABLE IF NOT EXISTS dq.settlement_match
(
    `match_date` Date,
    `gateway` LowCardinality(String),
    `outcome` LowCardinality(String),
    `gateway_txn_id` String,
    `order_number` String,
    `order_id` Nullable(Int64),
    `store_amount` Nullable(Decimal(14, 2)),
    `settled_amount` Nullable(Decimal(14, 2)),
    `checked_at` DateTime64(3)
)
ENGINE = ReplacingMergeTree(checked_at)
PARTITION BY toYYYYMM(match_date)
ORDER BY (match_date, gateway, gateway_txn_id, outcome);

CREATE TABLE IF NOT EXISTS dq.remittance_match
(
    `tracking_no` String,
    `courier` LowCardinality(String),
    `outcome` LowCardinality(String),
    `order_id` Nullable(Int64),
    `cod_amount` Decimal(14, 2),
    `remitted_amount` Nullable(Decimal(14, 2)),
    `delivered_at` DateTime64(3),
    `checked_at` DateTime64(3)
)
ENGINE = ReplacingMergeTree(checked_at)
ORDER BY tracking_no;

CREATE TABLE IF NOT EXISTS dq.completeness
(
    `checked_at` DateTime64(3),
    `hour_start` DateTime,
    `table_name` LowCardinality(String),
    `source_rows` UInt64,
    `warehouse_rows` UInt64,
    `source_amount` Decimal(18, 2),
    `warehouse_amount` Decimal(18, 2),
    `matched` Bool
)
ENGINE = MergeTree
ORDER BY (table_name, hour_start, checked_at)
TTL toDateTime(checked_at) + INTERVAL 90 DAY;

-- ------------------------------------------------------------------ stream-app outputs (Kafka JSON -> ClickHouse sink)
-- Apps send epoch milliseconds; the datetime columns are derived here.
CREATE TABLE IF NOT EXISTS bronze.dq_violations
(
    `violation_id` String,
    `rule_id` LowCardinality(String),
    `severity` LowCardinality(String),
    `order_id` Nullable(Int64),
    `ref` String,
    `amount` Nullable(Float64),
    `detail` String,
    `source` LowCardinality(String),
    `detected_at_ms` Int64,
    `detected_at` DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(detected_at_ms),
    `_ingested_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
ORDER BY violation_id
COMMENT 'Real-time integrity violations (integrity-monitor, stock-guard)';

CREATE TABLE IF NOT EXISTS bronze.alerts
(
    `alert_id` String,
    `alert_type` LowCardinality(String),
    `severity` LowCardinality(String),
    `alert_key` String,
    `title` String,
    `detail` String,
    `value` Nullable(Float64),
    `threshold` Nullable(Float64),
    `raised_at_ms` Int64,
    `raised_at` DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(raised_at_ms),
    `_ingested_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
ORDER BY alert_id
TTL toDateTime(_ingested_at) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS bronze.order_risk
(
    `order_id` Int64,
    `customer_id` Int64,
    `order_total` Float64,
    `risk_score` Float64,
    `model_version` String,
    `top_reasons` String,
    `scored_at_ms` Int64,
    `scored_at` DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(scored_at_ms),
    `_ingested_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(scored_at_ms)
ORDER BY order_id
COMMENT 'COD refusal risk per new order (rto-scorer)';

CREATE TABLE IF NOT EXISTS bronze.review_sentiment
(
    `review_id` Int64,
    `product_id` Int64,
    `rating` Int16,
    `language` LowCardinality(String),
    `sentiment` LowCardinality(String),
    `sentiment_score` Float64,
    `aspects` String,
    `enriched_at_ms` Int64,
    `enriched_at` DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(enriched_at_ms),
    `_ingested_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(enriched_at_ms)
ORDER BY review_id;

CREATE TABLE IF NOT EXISTS bronze.trending_products
(
    `sku_id` Int64,
    `window_start_ms` Int64,
    `window_end_ms` Int64,
    `views` UInt32,
    `carts` UInt32,
    `orders` UInt32,
    `score` Float64,
    `baseline` Float64,
    `ratio` Float64,
    `window_start` DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(window_start_ms),
    `_ingested_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
ORDER BY (sku_id, window_start_ms)
TTL toDateTime(_ingested_at) + INTERVAL 30 DAY;

-- ------------------------------------------------------------------ ML outputs
CREATE TABLE IF NOT EXISTS ml.forecast_daily
(
    `run_date` Date,
    `forecast_date` Date,
    `top_category` LowCardinality(String),
    `division` LowCardinality(String),
    `yhat` Float64,
    `yhat_lo` Float64,
    `yhat_hi` Float64,
    `model_version` String,
    `created_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(created_at)
ORDER BY (run_date, forecast_date, top_category, division);

CREATE TABLE IF NOT EXISTS ml.forecast_accuracy
(
    `evaluated_on` Date,
    `top_category` LowCardinality(String),
    `division` LowCardinality(String),
    `wape` Float64,
    `bias` Float64,
    `baseline_wape` Float64,
    `model_version` String
)
ENGINE = ReplacingMergeTree
ORDER BY (evaluated_on, top_category, division);

CREATE TABLE IF NOT EXISTS ml.model_metrics
(
    `model_name` LowCardinality(String),
    `version` String,
    `metric` LowCardinality(String),
    `value` Float64,
    `logged_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (model_name, logged_at);
