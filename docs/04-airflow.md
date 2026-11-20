# 04 · Airflow design

## 1. Airflow's job

Airflow is the **control plane**. Records move through Kafka in seconds; Airflow does the work that
needs schedules, dependencies, retries, approvals and an audit trail.

| Airflow does | Airflow does not |
|---|---|
| Build and test dbt models, publish finance tables (WAP) | Move individual orders or events |
| Run data-quality rules and reconciliations, manage exceptions | Run long-lived consumers |
| Ask people to approve money actions (refunds, write-offs, model promotion) | Hold business state |
| Load external report files, export the lake, train models | Replace stream apps for second-level reactions |
| Write decisions back to the store (reverse ETL) | |

## 2. Airflow features we use

Installed: Airflow **3.2.2**. Feature versions are when Airflow first shipped them.

| Feature | Since | Where we use it | Why |
|---|---|---|---|
| Task SDK (`airflow.sdk`), TaskFlow `@task` | 3.0 | every DAG | Stable public API for DAG authors |
| **Assets** (data-aware scheduling) | 2.4 → renamed 3.0 | dbt → DQ → recon → ML → reverse ETL chain | DAGs run when their input data is ready, not by guessing times |
| Conditional asset expressions `&` `\|` | 2.9 | `recon_payments_daily` waits for settlement file **and** finance mart | Precise readiness |
| Asset event extras (`outlet_events`) | 2.10 | dbt passes row counts and max `_source_ts` downstream | Downstream checks know what changed |
| **AssetWatcher** (event-driven scheduling) | 3.0 | `dq_triage_realtime` on Kafka `dq.violations.v1` | React to events without polling schedules |
| **Dynamic task mapping** (`expand`, mapped task groups) | 2.3 / 2.5 | one task per DQ rule, per table in recon, per region in forecasting | Config-driven, scales with rule count |
| TaskGroups | 2.0 | dbt models (via Cosmos), recon steps | Readable graphs |
| **Setup / teardown** tasks | 2.7 | WAP staging tables, temp extracts | Clean-up runs even when the work fails |
| **Deferrable operators** + triggerer | 2.2 | waiting for files, Kafka messages, long waits | Waiting costs no worker slot |
| `@task.short_circuit`, `@task.branch`, `@task.sensor` | 2.3–2.5 | WAP audit gate, "is CDC on?" guard | Logic in plain Python |
| **Human-in-the-loop operators** | 3.1 | refund approval, missing-transaction decisions, model promotion, destructive seed | Money and risky actions need a named approver and an audit trail |
| **Deadline Alerts** | 3.1 | `daily_business_report` done by 09:00 BDT, recon by 11:00 | Replaces old SLAs |
| Notifiers + callbacks | 2.6 | Telegram / Slack on failure, P1 results | One notification path for all DAGs |
| **Params + trigger form** | 2.6 | `run_scenario`, `seed_ecom_history`, backfills | Safe, typed manual runs |
| **Pools** and priority weights | 1.x | `oltp_read`, `oltp_write`, `clickhouse_heavy`, `ml_training`, `external_api` | Protect the store database and ClickHouse |
| **Custom timetable** | 2.2 | `BangladeshBankingDays` (Sun–Thu, minus holidays) for settlement recon | Finance runs only on banking days |
| `CronTriggerTimetable` | 2.3 | dbt every 15 min, reports at fixed Dhaka times | Runs at the time written, no interval confusion |
| **Backfills** run by the scheduler (UI / API) | 3.0 | re-run DQ, recon and marts for a date range | Visible, pausable backfills |
| **DAG versioning** + DAG bundles | 3.0 | every run linked to the code version; Git bundle in production | "Which code produced this number?" |
| `@task.docker` / KubernetesPodOperator | providers | ML training and NLP in their own images | Keeps heavy libs out of the Airflow image |
| Multiple executors (`executor=` per task) | 2.10 | production: Celery for short tasks, Kubernetes for heavy ones | Right cost per task |
| `ObjectStoragePath` | 2.8 | lake export (local disk now, S3/MinIO later, same code) | Storage-agnostic I/O |
| XCom object-storage backend | 2.9 | large results (DQ samples) | Keeps the metadata DB small |
| OpenLineage provider | 2.7 | lineage from Airflow and dbt | Trace any number to its sources |
| common.sql check operators | provider | table/column checks inside DQ DAGs | Standard checks with clear failure messages |
| Kafka provider (`ProduceToTopicOperator`, `AwaitMessageTrigger`) | provider | send scenarios to the simulator, model updates to stream apps | Airflow talks to the stream directly |
| REST API v2 + JWT | 3.0 | bootstrap, external triggers | Automation |
| Plugins (FastAPI app, React view) | 3.0 / 3.1 | optional "DQ exceptions" page inside the Airflow UI | One place for operators |
| Astronomer Cosmos | open source | renders each dbt model and test as Airflow tasks | Model-level retries and lineage |

Exact import paths for the 3.1+ features (HITL operators, Deadline Alerts, the Kafka
`MessageQueueTrigger`) are checked in Phase 0 against the installed providers before code is
written.

## 3. DAG catalog

| Domain | DAG | Trigger | What it does | Key features |
|---|---|---|---|---|
| Platform | *(compose one-shots)* | `docker compose up` | `oltp-init` (store DB, logins, tables), `kafka-init` (topics), `connect-init` (sink connectors), ClickHouse `initdb/` (databases, bronze, silver, users) | — |
| | `cdc_health_check` | every 5 min | checks connector/task status via Connect REST, restarts failed tasks (max 3), pages after that | short_circuit, notifier, retries with backoff |
| Source | `seed_ecom_history` | manual | loads 180 days of history, then enables CDC; refuses if CDC is already on | params, branch, **HITL approval** before destructive steps |
| | `run_scenario` | manual | sends a scenario (normal, campaign_11_11, bkash_outage, courier_delay, dq_chaos) to the simulator | params form, Kafka `ProduceToTopicOperator` |
| | `ingest_external_reports` | every 30 min | loads new gateway settlement and courier remittance files into `ext.*`, 50 files per mapped task | **dynamic mapping** over batches, emits assets |
| Transform | `dbt_build_core` | every 15 min | builds and tests silver→gold models | Cosmos task groups, emits one asset per mart, pool `clickhouse_heavy` |
| | `dbt_build_finance_wap` | daily 02:00 BDT | builds finance marts in `gold_staging`, audits, swaps in | **setup/teardown**, short_circuit gate, `EXCHANGE TABLES` |
| Quality | `dq_warehouse_checks` | assets: gold marts refreshed | runs every warehouse rule from `include/dq_rules/*.yml`; param `full_history` sweeps windowed rules over all rows | **dynamic mapping**, params |
| | `dq_triage_realtime` | Kafka `dq.violations.v1` (P1) | opens an exception, gathers evidence, asks finance/ops what to do | **AssetWatcher**, **HITL branch** |
| Recon | `recon_completeness_hourly` | hourly + 15 min grace | SQL Server vs silver counts and sums per table per hour; Kafka offset continuity | mapping over tables, pool `oltp_read` |
| | `recon_payments_daily` | settlement asset **and** finance asset; banking days | three-way match orders ↔ payments ↔ gateway settlement | conditional assets, **custom timetable**, HITL for unmatched |
| | `recon_cod_remittance_daily` | remittance asset | delivered COD parcels ↔ courier remittance lines | assets, deadline alert |
| | `recon_inventory_daily` | daily 03:00 BDT | Σ movements vs on_hand per SKU × warehouse | mapping over warehouses |
| ML | `ml_demand_forecast` | finance asset (daily) | weekly retrain, daily 30-day forecast per category × division and top SKUs | `@task.docker`, mapping per division, MLflow |
| | `ml_rto_model` | weekly | trains COD-risk model, compares with champion, **HITL** to promote, publishes `ml.model_updates.v1` | HITL, Kafka producer |
| | `review_insights_nightly` | daily 01:00 BDT | weekly aspect summaries per product (optional LLM) | pool `external_api`, deferrable waits |
| | `customer_segments_daily` | finance asset | RFM, lifetime value, churn risk | dbt + Python |
| Serve | `reverse_etl_ops` | assets: risk, restock marts (+ every 10 min fallback) | writes `ops.*` tables in SQL Server | pool `oltp_write` (2 slots) |
| | `lake_export_daily` | finance asset | gold → parquet partitions `dt=YYYY-MM-DD` | `ObjectStoragePath`, emits lake asset |
| | `daily_business_report` | 08:00 BDT | KPIs + DQ summary to management | **Deadline Alert** 09:00, notifier |
| Ops | `clickhouse_maintenance` | nightly | `OPTIMIZE … FINAL` on recent silver partitions, parts and TTL checks | pool `clickhouse_heavy`, low priority |

### Asset graph

```mermaid
flowchart LR
  SEED["seed_ecom_history"]
  DBT["dbt_build_core<br/>every 15 min"]
  WAP["dbt_build_finance_wap<br/>daily 02:00"]
  ING["ingest_external_reports<br/>file watcher"]
  DQW["dq_warehouse_checks"]
  TRI["dq_triage_realtime"]
  RP["recon_payments_daily"]
  RC["recon_cod_remittance_daily"]
  FC["ml_demand_forecast"]
  SEG["customer_segments_daily"]
  RETL["reverse_etl_ops"]
  LAKE["lake_export_daily"]
  RTO["ml_rto_model<br/>weekly"]

  A_OLTP(["oltp seeded"])
  A_GOLD(["gold marts"])
  A_FIN(["gold.finance_daily"])
  A_SET(["ext.gateway_settlements"])
  A_REM(["ext.courier_remittances"])
  A_DQV(["kafka dq.violations.v1"])
  A_FC(["ml.forecast_daily"])
  A_RISK(["gold.order_risk"])
  A_LAKE(["lake gold daily"])
  A_DQ(["dq.results"])

  SEED --> A_OLTP
  DBT --> A_GOLD
  DBT --> A_RISK
  A_GOLD --> DQW
  DQW --> A_DQ
  WAP --> A_FIN
  ING --> A_SET
  ING --> A_REM
  A_SET --> RP
  A_FIN --> RP
  A_REM --> RC
  A_FIN --> RC
  A_DQV --> TRI
  A_FIN --> FC
  FC --> A_FC
  A_FIN --> SEG
  A_FC --> RETL
  A_RISK --> RETL
  A_FIN --> LAKE
  LAKE --> A_LAKE
  A_LAKE --> RTO

  classDef dag fill:#e6f1f6,stroke:#0a6d8a,color:#17202b
  classDef asset fill:#fff4e0,stroke:#946d0c,color:#17202b
  class SEED,DBT,WAP,ING,DQW,TRI,RP,RC,FC,SEG,RETL,LAKE,RTO dag
  class A_OLTP,A_GOLD,A_FIN,A_SET,A_REM,A_DQV,A_FC,A_RISK,A_LAKE,A_DQ asset
```

Boxes are DAGs; rounded nodes are assets. A DAG with assets as inputs starts when they update.

## 4. Code layout

```
airflow/
├── dags/
│   ├── platform/      platform_bootstrap.py, cdc_health_check.py
│   ├── source/        seed_ecom_history.py, run_scenario.py, ingest_external_reports.py
│   ├── transform/     dbt_build_core.py, dbt_build_finance_wap.py
│   ├── quality/       dq_warehouse_checks.py, dq_triage_realtime.py, recon_*.py
│   ├── ml/            ml_demand_forecast.py, ml_rto_model.py, review_insights_nightly.py,
│   │                  customer_segments_daily.py
│   ├── serve/         reverse_etl_ops.py, lake_export_daily.py, daily_business_report.py
│   └── ops/           clickhouse_maintenance.py
├── include/
│   ├── dq_rules/      orders.yml, payments.yml, shipping.yml, inventory.yml, reviews.yml
│   ├── sql/           reconciliation and WAP SQL
│   └── calendars/     bd_holidays.yml
├── plugins/ecom/
│   ├── hooks/         clickhouse.py, kafka_connect.py
│   ├── operators/     reconcile.py (generic count/sum compare), exchange_tables.py
│   ├── notifiers/     telegram.py
│   └── timetables/    bd_banking_days.py
└── tests/             test_dag_integrity.py, test_dq_rules.py, test_timetables.py
```

## 5. Standards for every DAG

| Area | Standard |
|---|---|
| Defaults | `retries=3`, `retry_delay=2 min`, `retry_exponential_backoff=True`, `max_retry_delay=30 min`, `execution_timeout` on every task |
| Idempotency | Every task can re-run for its data interval and give the same result (MERGE / partition overwrite, never blind INSERT) |
| Concurrency | `max_active_runs=1` for anything that writes; pools for shared systems |
| Pools | `oltp_read` 4 · `oltp_write` 2 · `clickhouse_heavy` 3 · `ml_training` 1 · `external_api` 2 |
| Priority | DQ P1 and recon `priority_weight=10`; reports 5; maintenance 1 |
| Parsing | No heavy imports or I/O at top level (lesson from the 30 s parse timeout in June). `common.messaging`'s `MessageQueueTrigger` scans every installed provider on import (10 s per parse here): use the Kafka provider's `AwaitMessageTrigger` directly |
| Plugin code | LocalExecutor tasks fork from the scheduler, which imported `plugins/` when it started: after changing `plugins/ecom`, restart the scheduler and the triggerer, or tasks keep running the old code |
| Ownership | `owner`, `tags=[domain, tier]`, `doc_md` on every DAG |
| Connections | From environment / secrets backend, never in code |
| Notifications | `on_failure_callback` → Telegram notifier; P1 DQ also opens an exception |
| Tests | CI loads every DAG (no import errors, no cycles, owners and tags present) |

## 6. Sketches

These show the shape of the code. Import paths for 3.1+ features are confirmed in Phase 0.

### Rules as config → one mapped task per rule

```python
from pendulum import datetime
from airflow.sdk import DAG, Asset, task

GOLD_ORDERS = Asset("gold.fact_order_line")
GOLD_PAYMENTS = Asset("gold.fact_payment")

with DAG(
    dag_id="dq_warehouse_checks",
    schedule=(GOLD_ORDERS & GOLD_PAYMENTS),        # run when both were rebuilt
    start_date=datetime(2026, 11, 1, tz="Asia/Dhaka"),
    catchup=False,
    max_active_runs=1,
    tags=["quality", "tier1"],
):
    @task
    def load_rules() -> list[dict]:
        from ecom.dq import load_rules
        return load_rules("include/dq_rules", layer="warehouse")

    @task(pool="clickhouse_heavy")
    def run_rule(rule: dict) -> dict:
        from ecom.dq import execute_rule
        return execute_rule(rule)      # writes dq.results and dq.exceptions, returns a summary

    @task(trigger_rule="all_done")
    def scorecard(results: list[dict]) -> None:
        from ecom.dq import publish_scorecard
        publish_scorecard(results)     # fails the run if any P1 rule failed

    scorecard(run_rule.expand(rule=load_rules()))
```

### Write–audit–publish with setup/teardown

```python
from airflow.sdk import Asset, task

@task
def create_staging():            # CREATE TABLE gold_staging.finance_daily AS gold.finance_daily
    ...

@task
def build():                     # dbt build --select finance_daily --target staging
    ...

# ignore_downstream_trigger_rules=False: a failed audit skips publish but the teardown still runs
@task.short_circuit(ignore_downstream_trigger_rules=False)
def audit() -> bool:             # run P1/P2 rules on staging; False stops publish
    ...

@task(outlets=[Asset("gold.finance_daily")])
def publish():                   # EXCHANGE TABLES gold_staging.finance_daily AND gold.finance_daily
    ...

@task
def drop_staging():
    ...

s = create_staging()             # becomes the setup task through as_teardown below
s >> build() >> audit() >> publish() >> drop_staging().as_teardown(setups=s)
```

### Event-driven triage with a human decision

```python
from airflow.sdk import DAG, Asset, AssetWatcher
from airflow.providers.apache.kafka.triggers.await_message import AwaitMessageTrigger
from airflow.providers.standard.operators.hitl import HITLBranchOperator

# poll_interval=0: the provider sleeps poll_interval after *every* non-matching message, so the
# default 5 s let a burst of P2/P3 violations delay the next P1 by minutes. An idle topic still
# waits poll_timeout inside poll().
trigger = AwaitMessageTrigger(topics=["dq.violations.v1"], apply_function="ecom.dq.p1_violation",
                              poll_timeout=1, poll_interval=0)
violations = Asset("kafka.dq_violations_p1", watchers=[AssetWatcher(name="dq_p1", trigger=trigger)])

with DAG(dag_id="dq_triage_realtime", schedule=[violations], catchup=False, tags=["quality", "tier1"]):
    # open_exception >> collect_evidence >> decide >> [refund_duplicate, mark_false_positive, escalate]
    decide = HITLBranchOperator(
        task_id="decide",
        subject="Duplicate charge on order {{ ti.xcom_pull('open_exception')['order_id'] }}",
        options=["refund_duplicate", "mark_false_positive", "escalate"],
    )
```
