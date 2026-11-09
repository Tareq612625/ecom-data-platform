# 01 · Architecture

## 1. Goals

The platform exists to solve business problems a large marketplace has every day:

| Business goal | Measured by |
|---|---|
| See revenue, orders and conversion **live**, not tomorrow | dashboard freshness ≤ 15 s |
| **Stop money leaks**: duplicate charges, lost payments, unpaid deliveries, unremitted COD cash | money-at-risk (BDT) found and resolved per day |
| Avoid **stock-outs** during campaigns (11.11, Eid) | stock-out hours on top-selling SKUs |
| Cut **COD refusals (RTO)** | RTO rate on flagged vs unflagged orders |
| Catch **bad products and sellers** early from returns and reviews | time from first negative spike to action |
| Plan stock and staff with a **sales forecast** | forecast error (WAPE) vs a naive baseline |

**Non-goals.** We don't build the real storefront or a payment processor; a simulator plays the
store, gateways and couriers so every flow and failure can be produced on demand.

## 2. Scale targets

The design is sized for production. Local development runs the same components with less traffic.

| Metric | Normal day | Campaign peak (11.11) | Local dev |
|---|---:|---:|---:|
| Orders per day | 50,000 | 500,000 | ~300 history, ~8,600 live (6/min) |
| Orders per second (peak) | 3 | 40 | 0.1 (1 in a campaign scenario) |
| Click events per second (peak) | 300 | 4,000 | 5 |
| CDC change rows per second (peak, ~18 per order) | 60 | 800 | 20 |
| Active SKUs / customers / sellers | 100k / 1M / 5k | same | ~1k / 10k / 50 |
| End-to-end freshness (commit → warehouse) | p95 < 10 s | p95 < 30 s | p95 < 10 s |

## 3. System context

Who uses the platform and which outside systems feed it.

```mermaid
flowchart TB
  CUS(["Customers<br/>web and app"])
  MGT(["Management"])
  OPS(["Operations team"])
  FIN(["Finance team"])
  SEL(["Sellers"])
  SHOP["Storefront + store database<br/>simulated locally"]
  PGW["Payment gateways<br/>bKash, Nagad, Rocket, cards"]
  COU["Couriers<br/>Pathao, RedX, Steadfast, Sundarban"]
  PLAT["E-commerce data platform<br/>this project"]
  MSG["Telegram / Slack"]
  LLM["LLM API<br/>optional"]

  CUS --> SHOP
  SHOP -- "every change, in seconds" --> PLAT
  PGW -- "daily settlement files" --> PLAT
  COU -- "COD remittance files" --> PLAT
  PLAT -- "live dashboards" --> MGT
  PLAT -- "alerts, COD call list, restock list" --> OPS
  PLAT -- "reconciliation, exceptions to approve" --> FIN
  PLAT -- "seller scorecards" --> SEL
  PLAT -- "P1 alerts" --> MSG
  PLAT -. "nightly review summaries" .-> LLM
```

## 4. Container view

Every running component and what flows between them. Solid lines carry data; dotted lines are
Airflow's batch control work.

```mermaid
flowchart LR
  subgraph SRC["1 Sources"]
    SF["Storefront simulator v2<br/>traffic, lifecycle, scenarios"]
    OLTP[("SQL Server 2022<br/>ecom_oltp, 27 tables")]
    EXT["Report files<br/>settlements, remittances"]
  end
  subgraph CAP["2 Capture"]
    DBZ["Debezium SQL Server source<br/>Kafka Connect"]
  end
  subgraph BUS["3 Event bus"]
    K[["Kafka 4, KRaft"]]
    SR["Schema Registry<br/>Avro contracts"]
  end
  subgraph RT["4 Real-time apps, Quix Streams"]
    APPS["integrity-monitor, trending-detector,<br/>gateway-health, rto-scorer,<br/>review-enricher, stock-guard"]
    AR["alert-router"]
  end
  subgraph WH["5 Warehouse, ClickHouse"]
    CHS["ClickHouse sink<br/>Kafka Connect"]
    BR[("bronze<br/>every change")]
    SI[("silver<br/>current rows")]
    GO[("gold<br/>star schema, marts")]
  end
  subgraph SERVE["6 Serve and act"]
    BI["Superset dashboards"]
    NOTIFY["Telegram / Slack"]
    LAKE[("Parquet lake<br/>data/lake")]
  end
  subgraph CTRL["7 Control plane"]
    AF["Airflow 3<br/>dbt, DQ, recon, ML, reverse ETL"]
    MLF["MLflow<br/>tracking, registry"]
  end

  SF -- "SQL transactions" --> OLTP
  SF -- "click events" --> K
  SF -- "daily files" --> EXT
  OLTP -- "CDC change tables" --> DBZ
  DBZ -- "cdc.* topics" --> K
  DBZ -. "register schemas" .-> SR
  K -- "cdc.*, events.web.v1" --> APPS
  APPS -- "enriched.*, alerts.v1, dq.violations.v1" --> K
  K -- "alerts.v1, dq.violations.v1" --> AR
  AR --> NOTIFY
  K -- "all topics" --> CHS
  CHS --> BR
  BR -- "materialized views" --> SI
  SI -- "dbt models" --> GO
  GO --> BI
  LAKE --> BI
  EXT -- "file watcher" --> AF
  AF -. "dbt build and tests, load ext.*" .-> GO
  AF -. "reconcile, reverse ETL" .-> OLTP
  AF -. "daily export" .-> LAKE
  AF -. "train, register" .-> MLF
  MLF -. "approved model" .-> APPS
```

Each real-time app, with its input and output topics, is drawn in
[03 · Real-time apps](03-streaming.md#3-real-time-apps).

| Layer | Component | Job |
|---|---|---|
| 1 Sources | Storefront simulator v2 | Plays customers, store, gateways and couriers; injects scenarios (surges, outages, data faults). |
| | SQL Server 2022 `ecom_oltp` (container) | The store's system of record. CDC enabled on all 27 tables. |
| 2 Capture | Debezium | Snapshot once, then stream every committed change in log order. Hashes PII. |
| 3 Event bus | Kafka + Schema Registry | Durable ordered log; every message has a registered Avro schema. |
| 4 Real-time | Quix Streams apps | Stateful checks and scoring in seconds: integrity, trending, gateway health, COD risk, review sentiment, stock. |
| 5 Warehouse | ClickHouse (+ sink) | bronze keeps every version, silver keeps current rows, gold holds dbt-built star schema and marts. |
| 6 Serve | Superset, lake, notifications | Dashboards, daily parquet snapshots, alerts to people. |
| 7 Control | Airflow + MLflow | Builds and tests models, reconciles money, trains ML, writes decisions back to the store. |

## 5. One order across the platform

```mermaid
sequenceDiagram
  autonumber
  participant C as Customer
  participant SF as Storefront
  participant DB as SQL Server
  participant K as Kafka
  participant RT as Stream apps
  participant CH as ClickHouse
  participant AF as Airflow
  C->>SF: checkout with bKash
  SF->>DB: order, items, payment pending in one transaction with idempotency key
  DB-->>K: CDC orders, order_items, payments, about 1.5 s
  K->>RT: integrity-monitor opens order state, rto-scorer skips prepaid
  K->>CH: bronze then silver, about 3 s after commit
  SF->>DB: payment captured from gateway callback
  DB-->>K: CDC payments update
  SF->>DB: shipment created, picked, delivered
  DB-->>K: CDC shipments and shipment_events
  RT->>RT: check that delivered prepaid order has a captured payment
  alt payment missing
    RT->>K: dq.violations.v1 with DQ-004, severity P1
    K->>AF: AssetWatcher starts dq_triage_realtime
    AF->>AF: open exception, ask finance to decide in HITL task
  end
  C->>SF: review in Banglish
  SF->>DB: insert review
  DB-->>K: CDC reviews
  K->>RT: review-enricher adds language, sentiment, aspects
  AF->>CH: next morning, three-way match with gateway settlement file
```

## 6. Key decisions

| # | Decision | Chosen | Rejected because |
|---|---|---|---|
| D1 | How changes leave the store | Log-based CDC (Debezium) | App writing to DB *and* Kafka (dual write) loses or invents events when one write fails. |
| D2 | Event format | Avro + Schema Registry, BACKWARD compatibility | JSON without schemas breaks consumers silently. |
| D3 | Warehouse | ClickHouse | SQL Server is a row store, slow for scans; Iceberg needs object store + catalog + query engine. |
| D4 | Stream processing | Quix Streams (Python, stateful, exactly-once) | Flink is the large-company standard but needs ~2.5 GB of JVMs; topologies port to Flink SQL later. |
| D5 | Transformations | dbt on ClickHouse, run by Airflow via Cosmos | Hand-written SQL has no tests, docs or lineage. |
| D6 | Airflow's role | Control plane only, never in the hot path | Per-event work in Airflow can't meet seconds-level latency. |
| D7 | Warehouse layering | bronze / silver / gold | Without bronze history we can't rebuild, audit or build SCD2. |
| D8 | Finance tables | Write–audit–publish with atomic `EXCHANGE TABLES` | Publishing unchecked numbers to finance is worse than publishing late. |
| D9 | Data quality | Five layers: source constraints, stream, warehouse, reconciliation, human approval | Any single layer misses whole classes of errors (see [05](05-data-quality.md)). |
| D10 | ML runtime | Training in isolated containers (`@task.docker` / KubernetesPodOperator), registry in MLflow | Installing torch/LightGBM in the Airflow image bloats it and couples upgrades. |

## 7. Deployment

### Local (this PC: 16 GB RAM, Docker on WSL2)

All components run in Docker Compose, started by profile so they fit in memory
(raise WSL to 10 GB in `%USERPROFILE%\.wslconfig`). The store database runs in a **SQL Server
2022 container**: Debezium 3.7 is tested on SQL Server 2017–2022, not 2025, and a container makes
the whole stack reproducible. The host's SQL Server keeps only the legacy `ecom_airflow` database;
stop its services while the stack runs to free memory.

| Profile | Contains | RAM (planned caps) |
|---|---|---:|
| `core` | Airflow (LocalExecutor), Superset, ClickHouse | 4.5 GB |
| `stream` | Kafka, Schema Registry, Connect, SQL Server 2022, storefront simulator, stream apps | 4.5 GB |
| `ml` | MLflow (+ training containers while they run) | 0.5 GB |
| `ops` | Prometheus, Grafana, Kafka UI | 0.9 GB |

Kafka and ClickHouse data live in **named Docker volumes**, not Windows bind mounts (bind mounts
are slow and break file locking for these engines).

### Production

```mermaid
flowchart TB
  subgraph K8S["Kubernetes"]
    subgraph NS1["streaming"]
      KAF["Kafka, 3 brokers<br/>Strimzi, RF 3, min ISR 2"]
      KC["Kafka Connect, 2+ workers"]
      SRG["Schema Registry, 2"]
      APPS["Stream apps<br/>autoscale on consumer lag"]
    end
    subgraph NS2["warehouse"]
      CHC["ClickHouse<br/>2 shards x 2 replicas"]
      KEE["ClickHouse Keeper x 3"]
    end
    subgraph NS3["orchestration"]
      AFS["Airflow: 2 schedulers, API servers,<br/>dag-processor, 2 triggerers"]
      AFW["KubernetesExecutor pods"]
      MLS["MLflow"]
    end
    subgraph NS4["bi and observability"]
      SUP["Superset"]
      PROM["Prometheus, Grafana"]
    end
  end
  DBP[("SQL Server<br/>primary + readable secondary")]
  OBJ[("Object storage<br/>lake, Kafka tiered storage, backups")]
  DBP -- "CDC read from secondary" --> KC
  KAF --> OBJ
  CHC --> OBJ
  AFW --> OBJ
```

Production differences: Kafka tiered storage keeps 90 days cheaply; ClickHouse uses
`ReplicatedReplacingMergeTree`; Airflow runs DAG code from a Git DAG bundle (versioned); secrets
come from a vault; Debezium reads from the readable secondary so CDC adds no load to the primary.

## 8. Repository layout (target)

```
apache-airflow/                 (suggest renaming to ecom-data-platform/)
├── docker-compose.yaml         include: every stack below, grouped by profile
├── docs/                       this design
├── airflow/                    DAGs, plugins, include/ (dq_rules, sql, calendars), tests
├── dbt/                        dbt project: staging, intermediate, marts, tests, docs
├── kafka/                      broker, schema-registry, connect, kafka-ui, connect-init
│   ├── connectors/             Debezium + ClickHouse sink configs (JSON, in Git)
│   └── schemas/                Avro contracts for events and enriched topics
├── clickhouse/                 server config, users, initdb/ (bronze, silver, dq, ops DDL)
├── stream-apps/                integrity_monitor, trending, gateway_health, rto_scorer,
│                               review_enricher, stock_guard, alert_router, common/
├── storefront/                 simulator v2, scenario engine, report-file generators
├── mlflow/                     tracking server
├── superset/                   image + dashboards as code
├── monitoring/                 Prometheus rules, Grafana dashboards
├── data/                       landing/ (incoming files), lake/, models/, star_schema/ (legacy)
└── .github/workflows/          CI: lint, tests, dbt, schema compatibility, image builds
```

## 9. Technology versions (targets)

| Area | Choice |
|---|---|
| Orchestration | Apache Airflow 3.2.x (already running), Astronomer Cosmos for dbt |
| Source DB | SQL Server 2022 CU26 container (Developer edition), CDC + SQL Server Agent |
| CDC | Debezium 3.7 SQL Server connector on Kafka Connect (Confluent Platform 8.2 image) |
| Event bus | Apache Kafka 4.3 (KRaft), Confluent Schema Registry 8.2 |
| Stream apps | Python 3.12, Quix Streams |
| Warehouse | ClickHouse 26.8 LTS, ClickHouse Kafka Connect sink 1.7 |
| Modelling | dbt-core + dbt-clickhouse |
| ML | LightGBM, Nixtla MLForecast, scikit-learn, MLflow |
| BI | Apache Superset with `clickhouse-connect` |
| Observability | Prometheus, Grafana, kafka-exporter, OpenLineage (Marquez optional) |
