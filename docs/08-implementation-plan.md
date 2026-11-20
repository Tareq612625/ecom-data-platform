# 08 · Implementation plan

Nine phases. Each phase ends with something that runs and a test that proves it. Sizes assume one
engineer full time: **S** ≈ 2–3 days, **M** ≈ 1–2 weeks, **L** ≈ 3 weeks. Rough total ≈ 4–5 months.

## Status (9 Nov 2026)

| Phase | Code | Verified |
|---|---|---|
| P0 Foundations | done: SQL Server 2022 container, `.env` + generator, LocalExecutor, layout, CI | lint, unit tests, compose config; WSL memory and Airflow 3.1+ API spike still to do |
| P1 Streaming platform | done: `kafka/`, `clickhouse/`, connectors as files | compose config only; **not yet run on Docker** |
| P2 Source system v2 | done: 27-table schema, simulator, scenarios, chaos, report files | 21 tests on simulated history (state machine, money, stock, timestamps, ground truth) |
| P3 CDC to warehouse | done: `seed_ecom_history`, `cdc_health_check`, generated bronze/silver, Debezium + sink configs | DAG syntax and lint; DAG import test runs in the Airflow image (CI); **end-to-end run pending** |
| P4 dbt and Airflow transforms | done: dbt project (48 models, 37 tests; SCD2 from CDC), `dbt_build_core` (Cosmos), `dbt_build_finance_wap` (write-audit-publish), Superset *Live Orders* on ClickHouse | `dbt parse` with dbt 1.11.16; **not yet run against ClickHouse** |
| P5 Data quality and reconciliation | done: 17 rules as YAML, `dq_warehouse_checks`, `dq_triage_realtime` (AssetWatcher + HITL), 3 reconciliation DAGs on a banking-day timetable, `ingest_external_reports`, dead-letter check | rule validation and cross-component tests (state machine, rule SQL contract) |
| P6 Real-time analytics and alerts | done: 7 Quix Streams apps, stream-output sink connector, live marts, alert router | 8 unit tests on the app logic |
| P7 ML and advanced analytics | done: MLflow server, `ml_demand_forecast` (vs seasonal naive), `ml_rto_model` (champion/challenger + approval), `rto-scorer` sharing the feature code | 4 feature tests; **no model trained yet** |
| P8 Production hardening | done: Prometheus, Grafana, exporters, alert rules, StatsD metrics, pools, deadline alerts, `clickhouse_maintenance`, `reverse_etl_ops`, CI | compose config for every profile and stack |

Kubernetes deployment ([k8s/](../k8s/README.md)): plain YAML plus Helm for Kafka (Strimzi
operator), Airflow and kube-prometheus-stack. Validated against the Kubernetes 1.33 and CRD
schemas, and the Airflow values against the chart's schema; not yet deployed to a cluster.

All code exists; nothing has run end to end yet. First end-to-end run: `docker compose up -d
--build`, then trigger `seed_ecom_history` (see the root README). Items most likely to need
tuning on that run: Avro → ClickHouse type mapping in the sink, Debezium permissions, the HITL /
Kafka-provider operator arguments, Cosmos `dbt ls` inside the Airflow image, and the
schemaless-JSON sink for the stream-app topics.

## Phase order

```mermaid
flowchart LR
  P0["P0 Foundations<br/>S"] --> P1["P1 Streaming platform<br/>M"]
  P0 --> P2["P2 Source system v2<br/>L"]
  P1 --> P3["P3 CDC to warehouse<br/>M"]
  P2 --> P3
  P3 --> P4["P4 dbt and Airflow transforms<br/>M"]
  P3 --> P6["P6 Real-time analytics and alerts<br/>M"]
  P4 --> P5["P5 Data quality and reconciliation<br/>L"]
  P4 --> P7["P7 ML and advanced analytics<br/>L"]
  P5 --> P8["P8 Production hardening<br/>M"]
  P6 --> P8
  P7 --> P8
```

P1 and P2 can run in parallel with two people, as can P5, P6 and P7.

---

## P0 · Foundations (S)

**Goal:** a safe, versioned base with a reproducible store database.

- [x] Store database `ecom_oltp` in a SQL Server 2022 container with SQL Server Agent (replaces the
      host SQL Server for this platform: Debezium is tested on 2017–2022, and the host had TCP off)
- [x] `oltp-init` creates the database, logins `storefront`, `debezium`, `etl_read`, `reverse_etl`, and the schema
- [x] Secrets in a git-ignored root `.env` (template: `.env.example`)
- [ ] `%USERPROFILE%\.wslconfig`: `memory=10GB`; stop the host SQL Server services while the stack runs
- [x] `.gitignore`; `git init` (first commit left to you)
- [x] Airflow → LocalExecutor (drops Redis and the Celery worker locally)
- [x] Target folder layout ([01 §8](01-architecture.md#8-repository-layout-target))
- [x] CI skeleton: ruff, storefront tests, generated-files check, DAG integrity test
- [ ] **Spike:** confirm Deadline Alerts and AssetWatcher + Kafka trigger import paths in 3.2.2
      (HITL path confirmed: `airflow.providers.standard.operators.hitl`)

**Done when:** `docker compose up -d` starts the stack, `oltp-init` exits 0, and CI is green.

## P1 · Streaming platform (M)

**Goal:** Kafka, Schema Registry, Connect and ClickHouse running and proven with one table.

- [ ] `kafka/`: broker (KRaft), Schema Registry, Connect image with Debezium + ClickHouse sink plugins, Kafka UI, `connect-init` (registers connectors from JSON)
- [ ] `clickhouse/`: server, users, `initdb/` for `bronze`, `silver`, `dq`, `ops`; named volumes
- [ ] Root compose: profiles `core`, `stream`, `ml`, `ops`
- [ ] **Spike:** Debezium against SQL Server 2025 on one test table

**Done when:** an insert in the test table appears in ClickHouse silver in < 5 s; restarting any
container loses nothing; connectors come only from files in Git.

## P2 · Source system v2 (L)

**Goal:** a realistic marketplace that produces every flow and every failure on demand.

- [ ] DDL for the 27 tables with all constraints ([02](02-data-model.md))
- [ ] History generator: 60 days at ~300 orders/day, 10k customers, ~1k SKUs, 50 sellers, campaigns (double-date sales, Eid, Boishakh)
- [ ] Simulator v2: sessions and click events → `events.web.v1`; order lifecycle following the state machine; payment attempts with failures; couriers, failed deliveries, RTO; returns; reviews in Bangla/English/Banglish; stock reservations
- [ ] Scenario engine listening on `control.simulator.v1`: `normal`, `campaign_11_11`, `bkash_outage`, `courier_delay`, `dq_chaos` (each DQ rule injectable at a rate, with a ground-truth log)
- [ ] Daily report files into `data/landing/`: gateway settlements and courier remittances, with injected mismatches

**Done when:** the simulator runs 24 h at 6 orders/min without errors; each scenario changes
behaviour within 1 minute; report files arrive every day.

## P3 · CDC to warehouse (M)

**Goal:** every store change lands in bronze and silver, safely.

- [ ] `seed_ecom_history` DAG (HITL approval, then CDC enable on all 27 tables)
- [ ] Full Debezium config: PII hashing, unwrap, heartbeat, signal table
- [ ] ClickHouse sink for all `cdc.*` and `events.web.v1`, DLQ enabled
- [ ] bronze tables + silver `ReplacingMergeTree` + materialized views for all topics
- [ ] Avro contracts in `kafka/schemas/` + CI compatibility check
- [ ] `cdc_health_check` DAG

**Done when:** a manual completeness query shows store = silver for a full day; DLQ empty in a
normal run; Connect stopped for 10 minutes catches up with zero loss.

## P4 · dbt and Airflow transforms (M)

**Goal:** a tested gold layer built by Airflow.

- [ ] dbt project (`dbt/`): staging, intermediate, marts; SCD2 customer and product dimensions; tests
- [ ] `dbt_build_core` via Cosmos every 15 min, emitting one asset per mart
- [ ] `dbt_build_finance_wap` with setup/teardown and the audit gate
- [ ] Airflow standards: pools, default args, Telegram notifier, owners and tags, custom BD banking timetable
- [ ] Superset: ClickHouse driver; Executive Live dashboard
- [x] Retire the old `build_ecom_star_schema` (removed with the rest of the batch pipeline)

**Done when:** gold refreshes every 15 min with all dbt tests green; finance tables only change via
WAP; Executive Live shows a new order in ≤ 15 s.

## P5 · Data quality and reconciliation (L)

**Goal:** duplicate, missing and inconsistent transactions are caught, owned and resolved.

- [ ] Rules DQ-001 … DQ-017 as YAML; `dq_warehouse_checks` with dynamic task mapping
- [ ] `integrity-monitor` stream app (state machine and money rules)
- [ ] `recon_completeness_hourly`, `recon_payments_daily` (three-way match), `recon_cod_remittance_daily`, `recon_inventory_daily`
- [ ] `ingest_external_reports` with AssetWatcher on `data/landing/`
- [ ] `dq.exceptions` lifecycle; `dq_triage_realtime` with AssetWatcher on Kafka + HITL decisions
- [ ] Quarantine flags in gold; Data Quality and Finance & Reconciliation dashboards

**Done when:** a `dq_chaos` run is caught 100 % for P1 and ≥ 95 % for P2; stream P1s are detected in
< 1 min; money-at-risk equals the injected amount; a duplicate-charge refund can be approved in
Airflow and lands in `ops` in SQL Server.

## P6 · Real-time analytics and alerts (M)

**Goal:** the business hears about problems and opportunities in minutes.

- [ ] `gateway-health`, `trending-detector`, `stock-guard`, `review-enricher`, `alert-router`
- [ ] Operations and Product & Demand dashboards
- [ ] `run_scenario` DAG (params form → Kafka)

**Done when:** `bkash_outage` raises an alert in < 2 min; `campaign_11_11` updates the trending list
in < 5 min; alerts are deduplicated (one per key per 15 min).

## P7 · ML and advanced analytics (L)

**Goal:** forecasts, COD risk scores and customer segments that teams act on.

- [ ] MLflow service; `ecom_features` shared package
- [ ] `ml_demand_forecast` (MLForecast + LightGBM, backtests, champion/challenger)
- [ ] `gold.stockout_risk` → `reverse_etl_ops` → `ops.restock_recommendations`
- [ ] `ml_rto_model` (train, HITL promotion, `ml.model_updates.v1`) + `rto-scorer`
- [ ] `customer_segments_daily`; `review_insights_nightly` (LLM optional, off by default)
- [ ] Forecast and Customers & Reviews dashboards

**Done when:** forecast WAPE beats seasonal-naive on the backtest; risky COD orders appear in
`ops.order_risk_flags` < 5 s after placement; promoting a model needs an approval.

## P8 · Production hardening (M)

**Goal:** the platform can be trusted and operated.

- [ ] Prometheus, Grafana dashboards and alert rules for every SLO ([07](07-operations.md))
- [ ] Deadline Alerts on finance and report DAGs
- [ ] OpenLineage (Marquez optional)
- [ ] Secrets out of compose files; least-privilege logins and ClickHouse users
- [ ] Full CI/CD pipeline; DLQ replay tool; runbooks tested
- [ ] Load test: `campaign_11_11` × 10 for 1 hour; record capacity limits
- [ ] Production deployment notes (Helm values for Strimzi, ClickHouse operator, Airflow chart)

**Done when:** a game day (kill Connect, ClickHouse and one stream app during a surge) fires the
right alerts and recovers with reconciliation showing zero loss; CI blocks a breaking schema change.

---

## What happens to today's project

| Today | Becomes |
|---|---|
| `hello_world` | removed |
| `create_ecom_schema`, `generate_ecom_orders` (database `ecom_airflow`) | removed; replaced by `seed_ecom_history` on `ecom_oltp` |
| `build_ecom_star_schema` + `data/star_schema/` | removed; replaced by dbt gold marts in ClickHouse |
| `ecommerce_ml` (separate synthetic data, PyTorch) | removed; replaced by `ml_rto_model` / `ml_demand_forecast` on real order data |
| `airflow-bootstrap` compose service | removed; `seed_ecom_history` + `connect-init` set the platform up |
| Superset DuckDB dashboard | replaced: "E-commerce Analytics" now reads the ClickHouse warehouse (whole history), next to "Live Orders" |
| CeleryExecutor + Redis | LocalExecutor locally (P0); Celery/Kubernetes only in production |

## Risks

| Risk | Impact | Mitigation |
|---|---|---|
| Debezium doesn't support SQL Server 2025 | CDC blocked | resolved: `ecom_oltp` runs in a SQL Server 2022 container |
| Not enough RAM | services crash or swap | profiles, memory caps, WSL 10 GB, stop the `SA` instance |
| Airflow 3.1+ APIs differ from the sketches | rework | P0 spike before writing DAGs |
| Windows bind mounts slow or lock-unsafe for Kafka/ClickHouse | corruption, slowness | named Docker volumes only |
| Scope grows faster than phases close | nothing finishes | a phase starts only when the previous one's "done when" passes |
| Simulated data too clean | DQ looks better than reality | `dq_chaos` with ground truth; tune rates from real-world benchmarks |

## Decisions needed (defaults assumed in these docs)

| Decision | Default assumed |
|---|---|
| Marketplace (many sellers) or single shop | marketplace |
| LLM for review summaries | off; local models only |
| New store database name | `ecom_oltp` (the old `ecom_airflow` is no longer used) |
| Alert channel | Telegram (Slack optional) |
| Root folder name | rename to `ecom-data-platform` at P0 |
