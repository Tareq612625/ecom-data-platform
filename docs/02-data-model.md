# 02 · Data model

## 1. Design rules for the store database (`ecom_oltp`)

These rules stop most bad data before it exists (layer 1 of [data quality](05-data-quality.md)).

| Rule | Why |
|---|---|
| Every table has a surrogate `BIGINT` primary key | CDC and the warehouse key every change by it. |
| `created_at` and `updated_at` (`DATETIME2(3)`, UTC) on every table | Event time for streams, freshness checks, reconciliation windows. |
| Money is `DECIMAL(14,2)` BDT with `CHECK (amount >= 0)` | No floats, no negative charges. |
| **Idempotency keys are unique**: `orders.idempotency_key`, `payments.gateway_txn_id`, `refunds.gateway_refund_id`, `shipments.tracking_no` | A retried checkout or a repeated gateway callback can't create a second row. |
| Status columns have `CHECK (status IN (...))` | Unknown statuses are rejected. |
| Allowed status transitions are enforced by the app and re-checked by `integrity-monitor` | The database can't express "delivered only after shipped"; the stream can. |
| Foreign keys everywhere, no cascading deletes | Orphans are impossible at the source. |
| One review per purchased line: unique `reviews.order_item_id` | Non-buyers can't review; one buyer can't review twice. |

## 2. Domains

```mermaid
flowchart LR
  CUS["Customers<br/>customers, addresses"]
  CAT["Catalog<br/>categories, brands, sellers,<br/>products, product_variants, price_history"]
  INV["Inventory<br/>warehouses, inventory,<br/>inventory_movements"]
  MKT["Marketing<br/>campaigns, coupons"]
  ORD["Orders<br/>orders, order_items,<br/>order_status_history, order_coupons"]
  PAY["Payments<br/>payments, payment_attempts, refunds"]
  SHP["Shipping<br/>couriers, shipments, shipment_events"]
  RET["Returns<br/>returns, return_items"]
  REV["Reviews<br/>reviews, review_votes"]
  CUS --> ORD
  CAT --> ORD
  MKT --> ORD
  INV --> ORD
  ORD --> PAY
  ORD --> SHP
  ORD --> RET
  RET --> PAY
  ORD --> REV
```

## 3. Entity relationships

### Order to cash

```mermaid
erDiagram
  customers ||--o{ addresses : has
  customers ||--o{ orders : places
  addresses ||--o{ orders : "ships to"
  orders ||--|{ order_items : contains
  orders ||--o{ order_status_history : "status log"
  orders ||--o{ order_coupons : uses
  coupons ||--o{ order_coupons : "applied in"
  orders ||--o{ payments : "paid by"
  payments ||--o{ payment_attempts : tries
  payments ||--o{ refunds : "refunded by"
  orders ||--o{ shipments : "shipped in"
  couriers ||--o{ shipments : carries
  shipments ||--o{ shipment_events : tracks
  orders ||--o{ returns : "returned via"
  returns ||--|{ return_items : contains
  order_items ||--o{ return_items : "returned as"
  returns ||--o{ refunds : triggers

  orders {
    bigint order_id PK
    varchar order_number UK
    varchar idempotency_key UK
    bigint customer_id FK
    bigint shipping_address_id FK
    varchar channel "web or app"
    varchar status "see state machine"
    varchar payment_method "bkash nagad rocket card cod"
    decimal subtotal
    decimal discount_total
    decimal shipping_fee
    decimal total_amount "CHECK equals subtotal minus discount plus shipping"
    datetime2 placed_at
    datetime2 updated_at
  }
  order_items {
    bigint order_item_id PK
    bigint order_id FK
    bigint sku_id FK
    bigint seller_id FK
    int quantity "CHECK greater than 0"
    decimal unit_price
    decimal discount
    decimal line_total
  }
  payments {
    bigint payment_id PK
    bigint order_id FK
    varchar method
    varchar gateway_txn_id UK "null until gateway answers"
    decimal amount
    varchar status "pending authorized captured failed refunded"
    datetime2 captured_at
  }
  payment_attempts {
    bigint attempt_id PK
    bigint payment_id FK
    varchar result "success declined timeout error"
    varchar error_code
    int gateway_latency_ms
    datetime2 attempted_at
  }
  refunds {
    bigint refund_id PK
    bigint payment_id FK
    bigint return_id FK "null for cancellations"
    varchar gateway_refund_id UK
    decimal amount "CHECK greater than 0"
    varchar status
  }
  shipments {
    bigint shipment_id PK
    bigint order_id FK
    bigint courier_id FK
    bigint warehouse_id FK
    varchar tracking_no UK
    decimal cod_amount "0 for prepaid"
    datetime2 promised_at
    datetime2 delivered_at
    varchar status
  }
  shipment_events {
    bigint event_id PK
    bigint shipment_id FK
    varchar event_type "picked in_transit out_for_delivery delivered failed_attempt rto_initiated rto_received"
    varchar location
    datetime2 event_at
  }
  returns {
    bigint return_id PK
    bigint order_id FK
    varchar reason_code "damaged wrong_item size fake_product changed_mind late"
    varchar status "requested approved received refunded rejected"
    datetime2 requested_at
  }
```

### Catalog, inventory, marketing, reviews

```mermaid
erDiagram
  categories ||--o{ categories : "parent of"
  categories ||--o{ products : groups
  brands ||--o{ products : brands
  sellers ||--o{ products : lists
  products ||--|{ product_variants : "has SKUs"
  product_variants ||--o{ price_history : "price log"
  product_variants ||--o{ inventory : "stocked as"
  warehouses ||--o{ inventory : holds
  product_variants ||--o{ inventory_movements : moves
  warehouses ||--o{ inventory_movements : "moves in"
  campaigns ||--o{ coupons : issues
  product_variants ||--o{ order_items : "sold as"
  order_items ||--o| reviews : "reviewed once"
  customers ||--o{ reviews : writes
  reviews ||--o{ review_votes : "voted on"

  product_variants {
    bigint sku_id PK
    bigint product_id FK
    varchar sku_code UK
    varchar size
    varchar color
    decimal list_price
    decimal cost_price
  }
  inventory {
    bigint sku_id PK, FK
    bigint warehouse_id PK, FK
    int on_hand "CHECK at least 0"
    int reserved "CHECK at most on_hand"
    datetime2 updated_at
  }
  inventory_movements {
    bigint movement_id PK
    bigint sku_id FK
    bigint warehouse_id FK
    int qty_delta
    varchar reason "sale return restock adjustment"
    bigint ref_order_id
  }
  reviews {
    bigint review_id PK
    bigint order_item_id FK, UK
    bigint customer_id FK
    bigint product_id FK
    tinyint rating "CHECK 1 to 5"
    nvarchar body "Bangla, English or Banglish"
    varchar status "published hidden"
    datetime2 created_at
  }
  campaigns {
    bigint campaign_id PK
    varchar name "11.11, Eid sale, Boishakh"
    datetime2 starts_at
    datetime2 ends_at
  }
```

## 4. Table catalog (27 tables)

| Domain | Table | Grain (one row per) | Integrity guards |
|---|---|---|---|
| Customers | `customers` | customer | UK email, UK phone |
| | `addresses` | address | FK customer; division/district from a fixed list |
| Catalog | `categories` | category node (tree) | FK parent |
| | `brands` | brand | UK name |
| | `sellers` | seller | UK trade licence |
| | `products` | product listing | FK seller, brand, category |
| | `product_variants` | SKU (size × colour) | UK sku_code, CHECK price ≥ 0 |
| | `price_history` | price period per SKU | no overlapping periods (app + DQ) |
| Inventory | `warehouses` | fulfilment centre | |
| | `inventory` | SKU × warehouse | CHECK on_hand ≥ 0, reserved ≤ on_hand |
| | `inventory_movements` | stock change | Σ movements = on_hand (DQ-013 recon) |
| Marketing | `campaigns` | campaign | ends_at > starts_at |
| | `coupons` | coupon | UK code, usage ≤ max_uses |
| Orders | `orders` | order | UK order_number, UK idempotency_key, CHECK total formula |
| | `order_items` | order line | CHECK quantity > 0, line_total formula |
| | `order_status_history` | status change | FK order |
| | `order_coupons` | coupon used on an order | PK (order_id, coupon_id) |
| Payments | `payments` | payment of an order | UK gateway_txn_id |
| | `payment_attempts` | gateway call | FK payment |
| | `refunds` | refund | UK gateway_refund_id, CHECK amount > 0 |
| Shipping | `couriers` | courier company | |
| | `shipments` | parcel | UK tracking_no |
| | `shipment_events` | tracking scan | FK shipment |
| Returns | `returns` | return request | FK order |
| | `return_items` | returned line | qty ≤ ordered qty (app + DQ) |
| Reviews | `reviews` | review of a purchased line | UK order_item_id, CHECK rating 1–5 |
| | `review_votes` | helpful vote | PK (review_id, customer_id) |

Not in the 27: `dbo.debezium_signal` (CDC control) and the `ops` schema that Airflow writes back to
(`ops.order_risk_flags`, `ops.restock_recommendations`, `ops.dq_exceptions`).

## 5. Order state machine

The app enforces it; `integrity-monitor` re-checks every change (rule DQ-007).

```mermaid
stateDiagram-v2
  [*] --> placed
  placed --> payment_pending: prepaid
  placed --> confirmed: COD
  placed --> cancelled: customer
  payment_pending --> paid: captured
  payment_pending --> cancelled: failed or timeout
  paid --> confirmed
  paid --> cancelled: customer, refund due
  confirmed --> packed
  confirmed --> cancelled: customer or ops
  packed --> shipped
  shipped --> out_for_delivery
  out_for_delivery --> delivered
  out_for_delivery --> delivery_failed
  delivery_failed --> out_for_delivery: retry
  delivery_failed --> rto: returned to origin
  delivered --> return_requested
  return_requested --> returned: item received
  returned --> refunded
  cancelled --> refunded: if it was paid
  rto --> refunded: if it was prepaid
  delivered --> [*]
  refunded --> [*]
  rto --> [*]
  cancelled --> [*]
```

## 6. Click events (Kafka only)

Behaviour data never touches the store database. The storefront sends it straight to
`events.web.v1` (Avro, key = `session_id`, so one session stays in order).

| Field | Type | Notes |
|---|---|---|
| `event_id` | string (UUID) | dedupe key |
| `event_type` | enum | `session_start`, `product_view`, `search`, `add_to_cart`, `remove_from_cart`, `wishlist_add`, `checkout_start` |
| `event_time` | timestamp-millis | when it happened on the device |
| `session_id`, `anonymous_id` | string | |
| `customer_id` | long, nullable | null until login |
| `sku_id`, `product_id`, `price` | nullable | for product events |
| `search_query` | string, nullable | |
| `channel`, `device`, `utm_source`, `utm_campaign` | string | attribution |
| `division` | string | from IP / profile |

Orders are **not** taken from click events; they come from CDC. Clicks explain *why*, CDC records
*what happened*.

## 7. Kafka topics

| Topic | Key | Partitions prod / local | Retention | Producer → consumers |
|---|---|---|---|---|
| `cdc.ecom_oltp.dbo.orders` | order_id | 6 / 3 | 7 d (+90 d tiered) | Debezium → sink, integrity-monitor, rto-scorer |
| `cdc.ecom_oltp.dbo.order_items` | order_item_id | 12 / 3 | 7 d | Debezium → sink, trending-detector |
| `cdc.ecom_oltp.dbo.payments` | payment_id | 6 / 3 | 7 d | Debezium → sink, integrity-monitor |
| `cdc.ecom_oltp.dbo.payment_attempts` | attempt_id | 6 / 3 | 7 d | Debezium → sink, gateway-health |
| `cdc.ecom_oltp.dbo.shipments`, `shipment_events` | PK | 12 / 3 | 7 d | Debezium → sink, integrity-monitor |
| `cdc.ecom_oltp.dbo.inventory` | sku_id + warehouse_id | 6 / 1 | compacted | Debezium → sink, stock-guard |
| `cdc.ecom_oltp.dbo.reviews` | review_id | 3 / 3 | 7 d | Debezium → sink, review-enricher |
| other 19 `cdc.*` tables | PK | 3 / 1–3 | compacted (reference) or 7 d (transactions) | Debezium → sink |
| `events.web.v1` | session_id | 24 / 3 | 3 d | storefront → sink, trending-detector |
| `enriched.order_risk.v1` | order_id | 6 / 3 | 7 d | rto-scorer → sink |
| `enriched.review_sentiment.v1` | review_id | 3 / 1 | 7 d | review-enricher → sink |
| `enriched.trending_products.v1` | sku_id | 3 / 1 | 3 d | trending-detector → sink |
| `dq.violations.v1` | order_id | 3 / 1 | 30 d | integrity-monitor, stock-guard → sink, alert-router, Airflow |
| `alerts.v1` | alert_key | 3 / 1 | 14 d | stream apps → alert-router, sink |
| `control.simulator.v1` | scenario | 1 / 1 | 7 d | Airflow → storefront |
| `ml.model_updates.v1` | model_name | 1 / 1 | compacted | Airflow → rto-scorer, review-enricher |
| `dlq.clickhouse-sink`, `dlq.stream-apps` | original | 3 / 1 | 14 d | failed records + error headers |

Production: replication factor 3, `min.insync.replicas=2`, producers `acks=all` with idempotence.

## 8. Warehouse layers (ClickHouse)

| Database | Built by | Engine | Content |
|---|---|---|---|
| `bronze` | ClickHouse sink | `MergeTree`, partition by month, TTL 90 d | Every change row + `_op`, `_source_ts`, `_lsn`, `_kafka_partition`, `_kafka_offset`, `_ingested_at` |
| `silver` | materialized view per bronze table | `ReplacingMergeTree(_version, _is_deleted)` | Current row per primary key; `_version` = commit LSN |
| `gold` | dbt (views for live marts, tables for heavy ones) | views / `MergeTree` / refreshable MVs | Star schema and business marts |
| `gold_staging` | dbt (WAP) | same as gold | Finance tables waiting for audit |
| `ext` | Airflow file loads | `MergeTree` | Gateway settlements, courier remittances |
| `dq` | Airflow, integrity-monitor | `MergeTree` / `ReplacingMergeTree` | Rule results, violations, exceptions, quarantine |
| `ml` | Airflow | `MergeTree` | Forecasts, scores, model metrics |

### Gold star schema

```mermaid
erDiagram
  dim_date ||--o{ fact_order_line : "order date"
  dim_customer ||--o{ fact_order_line : "as of order time"
  dim_product ||--o{ fact_order_line : "as of order time"
  dim_seller ||--o{ fact_order_line : "sold by"
  dim_geo ||--o{ fact_order_line : "ship to"
  dim_campaign ||--o{ fact_order_line : during
  dim_channel ||--o{ fact_order_line : via
  dim_date ||--o{ fact_payment : "paid on"
  dim_payment_method ||--o{ fact_payment : via
  dim_courier ||--o{ fact_shipment : by
  dim_geo ||--o{ fact_shipment : "delivered to"
  dim_product ||--o{ fact_return_line : returned
  dim_product ||--o{ fact_review : about
  dim_product ||--o{ fact_inventory_daily : stock
  dim_product ||--o{ fact_forecast_daily : forecast

  fact_order_line {
    bigint order_item_id PK
    bigint order_id
    int date_key FK
    bigint customer_sk FK "SCD2 version at order time"
    bigint product_sk FK "SCD2 version at order time"
    bigint seller_key FK
    int geo_key FK
    int campaign_key FK
    varchar order_status
    varchar payment_status
    varchar delivery_status
    int quantity
    decimal gross_amount
    decimal discount_amount
    decimal net_amount
    bool is_completed
    bool is_returned
    varchar dq_status "ok flagged quarantined"
  }
  dim_customer {
    bigint customer_sk PK
    bigint customer_id
    varchar segment
    varchar division
    varchar email_hash
    datetime valid_from
    datetime valid_to
    bool is_current
  }
  fact_payment {
    bigint payment_id PK
    bigint order_id
    varchar method
    decimal amount
    varchar status
    int attempts
    varchar settlement_status "matched unsettled mismatch"
  }
  fact_shipment {
    bigint shipment_id PK
    bigint order_id
    int promised_minutes
    int actual_minutes
    bool sla_breached
    bool is_rto
    decimal cod_amount
    varchar remittance_status
  }
```

### Gold marts

| Mart | Grain | Used by |
|---|---|---|
| `sales_live` | minute × division × channel | Executive Live dashboard |
| `funnel_hourly` | hour × channel | conversion: session → view → cart → checkout → order |
| `trending_products` | SKU × 15-min window | Product & Demand dashboard, restock alerts |
| `stockout_risk` | SKU × warehouse × day | restock list (reverse ETL) |
| `courier_sla_daily` | courier × division × day | Operations dashboard, courier reviews |
| `payment_gateway_health` | method × 5 min | Finance and Operations |
| `returns_by_reason` | product × seller × reason × week | seller quality |
| `review_insights` | product × week | sentiment, top aspects, summary |
| `customer_rfm` | customer × day | segments, churn risk, lifetime value |
| `finance_daily` | day × method | revenue, refunds, settlements (WAP-published) |
| `forecast_accuracy` | category × division × week | forecast monitoring |
| `dq_scorecard` | rule × day | Data Quality dashboard |
