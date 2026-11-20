# E-commerce Data Platform

A Bangladeshi marketplace streamed in real time from its store database to a warehouse:
SQL Server → Debezium CDC → Kafka → ClickHouse, with Airflow as the control plane.
Design: [docs/](docs/README.md) · build plan: [docs/08-implementation-plan.md](docs/08-implementation-plan.md).

```
airflow/      control plane: DAGs, shared code (plugins/ecom), DQ rules, tests   profile core
clickhouse/   warehouse: bronze / silver (generated), dq, ext, ml, users         profile core
superset/     dashboards on ClickHouse: E-commerce Analytics, Live Orders         profile core
dbt/          gold layer: staging → intermediate → marts (core, live, finance)   run by Airflow
storefront/   the store: SQL Server 2022 + simulator (Python package)            profile stream
kafka/        Kafka, Schema Registry, Connect, connector configs, Avro           profile stream
stream-apps/  7 Quix Streams apps: integrity, gateway health, trending, ...      profile apps
ml/           demand forecast + COD-refusal (RTO) model, MLflow server           profile ml
monitoring/   Prometheus, Grafana, Kafka / StatsD exporters, alert rules        profile ops
k8s/          Kubernetes: plain YAML + Helm values (Strimzi for Kafka, Airflow, Prometheus)
tests/        cross-component checks (state machine, DQ rules, SQL contracts, k8s files)
docs/         architecture, data model, streaming, Airflow, data quality, plan
tools/        make_env.py (creates .env with random secrets)
data/         shared files: landing/ (settlement and remittance files), lake/ (Parquet export)
```

## Run it

Needs Docker Desktop with about 9 GB for Docker (`[wsl2] memory=10GB` in `%USERPROFILE%\.wslconfig`).
Stop the SQL Server services installed on Windows while the stack runs; the store database runs
in a container.

```bash
python tools/make_env.py          # once: .env with random secrets (git-ignored)
docker compose up -d --build      # core + stream profiles (see COMPOSE_PROFILES in .env)
docker compose ps -a              # one-shot jobs (oltp-init, kafka-init, connect-init, airflow-init) show Exited (0)
```

The other profiles come later, once data is flowing. Each needs more memory, so check it on
the first run:

```bash
docker compose --profile apps up -d --build   # stream apps (real-time DQ, alerts, enrichment, RTO scoring)
docker compose --profile ml up -d --build     # MLflow + the image the ML DAGs run
docker compose --profile ops up -d            # Prometheus, Grafana, Kafka UI, Kafka exporter
```

Or set `COMPOSE_PROFILES=core,stream,apps,ml,ops` in `.env`.

Then in Airflow (http://localhost:8080, `admin` / `admin`):

1. Unpause and trigger **`seed_ecom_history`**, then approve it under *Required actions*. It loads
   60 days of history (~18k orders), turns on CDC and registers the Debezium connector. The
   history then streams into ClickHouse and the simulator starts trading (~6 orders/min).
2. Unpause **`cdc_health_check`** (restarts failed connectors every 5 minutes).
   Once the history has arrived, trigger **`dq_warehouse_checks`** with `full_history = true`:
   its windowed rules (duplicate orders, illegal status changes) otherwise only check the last 7 days.
3. Try a scenario with **`run_scenario`**: `campaign_11_11`, `bkash_outage`, `courier_delay`, `dq_chaos`.
4. Unpause the rest as you need them:

| Folder | DAGs | What they do |
|---|---|---|
| `transform/` | `dbt_build_core`, `dbt_build_finance_wap` | dbt gold layer via Cosmos; finance with write-audit-publish |
| `quality/` | `dq_warehouse_checks`, `dq_triage_realtime`, `recon_payments_daily`, `recon_cod_remittance_daily`, `recon_completeness_hourly` | 17 DQ rules, Kafka-triggered P1 triage with human approval, gateway / courier reconciliation |
| `source/` | `ingest_external_reports` | loads settlement and remittance files from `data/landing/` |
| `ml/` | `ml_demand_forecast`, `ml_rto_model` | 30-day forecast; RTO model with champion/challenger and approval |
| `serve/` | `reverse_etl_ops`, `lake_export_daily`, `daily_business_report` | risk scores and exceptions back to the store, Parquet lake, daily report |
| `ops/` | `clickhouse_maintenance` | nightly `OPTIMIZE … FINAL` on silver, warns on too many parts |

Check the pipeline:

```sql
-- ClickHouse (http://localhost:8123/play, user admin, password CLICKHOUSE_ADMIN_PASSWORD in .env)
SELECT * FROM dq.cdc_freshness ORDER BY seconds_behind_source DESC;
SELECT status, count() FROM silver.orders FINAL GROUP BY status;
```

| Service | URL / port |
|---|---|
| Airflow | http://localhost:8080 |
| Superset | http://localhost:8088 |
| ClickHouse HTTP | http://localhost:8123 |
| Kafka Connect REST | http://localhost:8083 |
| Schema Registry | http://localhost:8081 |
| Kafka (from Windows) | localhost:29094 |
| SQL Server (store) | localhost,14330 |
| MLflow (profile ml) | http://localhost:5000 |
| Grafana (profile ops, `admin` / `GRAFANA_ADMIN_PASSWORD`) | http://localhost:3000 |
| Prometheus (profile ops) | http://localhost:9090 |
| Kafka UI (profile ops) | http://localhost:8085 |

Ports 8080 and 29094 can be changed in `.env` (`AIRFLOW_WEB_PORT`, `KAFKA_EXTERNAL_PORT`) if
another project already uses them.

`docker compose down` stops everything and keeps the data. Each folder can also run alone, e.g.
`docker compose --env-file .env -f kafka/docker-compose.yaml --profile stream up -d`.

### On Kubernetes

The same platform runs on Kubernetes: the YAML files in [k8s/](k8s/README.md), with Helm for
Kafka (Strimzi operator), Airflow and monitoring. [k8s/README.md](k8s/README.md) has the
commands, step by step.

## Develop

```bash
pip install -e "storefront[dev]" -e "ml[dev]" -e "stream-apps[dev]"
ruff check .                                  # lint
pytest storefront/tests stream-apps/tests ml/tests tests
python -m storefront generate                 # after changing storefront/src/storefront/schema.py
(cd dbt && dbt parse)                         # needs dbt-core 1.11 + dbt-clickhouse 1.10
docker compose run --rm --no-deps --entrypoint bash airflow-scheduler -c "pip install -q pytest && pytest -q /opt/airflow/tests"
```

`storefront/src/storefront/schema.py` is the single source of truth for the 27 store tables;
`generate` rewrites the SQL Server DDL, the ClickHouse bronze/silver DDL and both connector
configs from it. CI fails if they're out of date.

After changing `airflow/plugins/ecom`, restart `airflow-scheduler` and `airflow-triggerer`: tasks
fork from the scheduler, which imported the plugins when it started, so they would keep the old
code. DAG files and `include/` are re-read on their own.
