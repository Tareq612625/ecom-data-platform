-- Click events from Kafka `events.web.v1` (contract: kafka/schemas/events.web.v1.avsc).
-- ReplacingMergeTree on the event key removes duplicates from at-least-once delivery.
CREATE TABLE IF NOT EXISTS bronze.web_events
(
    `event_id` String,
    `event_type` LowCardinality(String),
    `event_time` DateTime64(3),
    `session_id` String,
    `anonymous_id` String,
    `customer_id` Nullable(Int64),
    `sku_id` Nullable(Int64),
    `product_id` Nullable(Int64),
    `price` Nullable(Decimal(14, 2)),
    `search_query` Nullable(String),
    `channel` LowCardinality(String),
    `device` LowCardinality(String),
    `utm_source` Nullable(String),
    `utm_campaign` Nullable(String),
    `division` Nullable(String),
    `_kafka_topic` String,
    `_kafka_partition` Int32,
    `_kafka_offset` Int64,
    `_ingested_at` DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (event_type, event_time, event_id)
TTL toDateTime(event_time) + INTERVAL 30 DAY
COMMENT 'Storefront click events';
