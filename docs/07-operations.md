# 07 · Operations

## 1. Service level objectives

| SLO | Target | Measured by | Alert |
|---|---|---|---|
| Freshness: commit → silver | p95 < 10 s (campaign < 30 s) | `gold.ops_freshness` | Grafana, 5 min above target |
| Completeness | 100 % of closed hours match store vs warehouse | `recon_completeness_hourly` | P1 on any mismatch |
| P1 detection (stream rules) | < 1 min from the bad change | violation time − change time | Grafana |
| Finance tables ready | `finance_daily` published by 04:00 BDT | Deadline Alert on `dbt_build_finance_wap` | Telegram |
| Daily report delivered | by 09:00 BDT | Deadline Alert on `daily_business_report` | Telegram |
| Dashboards available | 99.5 % during 08:00–24:00 BDT | Superset health check | Grafana |
| Consumer lag | < 30 s worth of messages per group | kafka-exporter | Grafana |

## 2. Observability

```mermaid
flowchart LR
  subgraph SOURCES["Metric sources"]
    KX["kafka-exporter<br/>lag, offsets"]
    JMX["Kafka and Connect JMX"]
    CHM["ClickHouse /metrics<br/>and system tables"]
    AFM["Airflow metrics<br/>OpenTelemetry or StatsD"]
    APPM["stream apps<br/>Prometheus client"]
  end
  PROM["Prometheus"]
  GRAF["Grafana dashboards"]
  ALERT["Alertmanager"]
  TG["Telegram / Slack"]
  KX --> PROM
  JMX --> PROM
  CHM --> PROM
  AFM --> PROM
  APPM --> PROM
  PROM --> GRAF
  PROM --> ALERT
  ALERT --> TG
```

| Grafana dashboard | Shows |
|---|---|
| Pipeline overview | freshness per table, lag per consumer group, DLQ depth, connector state |
| Kafka | throughput, under-replicated partitions, disk |
| ClickHouse | inserts/s, parts per partition, merges, query latency, memory |
| Airflow | DAG run duration, failures, pool usage, queued tasks, triggerer health |
| Stream apps | processed/s, state size, processing latency, errors |

**Lineage**: the OpenLineage provider in Airflow and the dbt integration emit lineage events
(optional Marquez UI), so any gold number can be traced back to its source tables and the job
versions that built it.

## 3. Security

| Area | Rule |
|---|---|
| Secrets | No passwords in compose files or Git. Local: `.env` files (git-ignored) and Docker secrets. Production: a vault-backed Airflow secrets backend. |
| Store DB logins | one login per job, least privilege (table below); `sa` used only by a DBA |
| ClickHouse users | `ingest` (insert bronze), `transform` (dbt), `bi_readonly` (Superset), `airflow_dq` (read + write `dq`) |
| PII | email and phone hashed by Debezium before they leave the store; no names/addresses in gold; raw PII stays in SQL Server |
| Access in BI | Superset roles per team; row-level security for seller views |
| Kafka (production) | SASL/SCRAM + TLS, ACLs per service account |
| Audit | Airflow keeps who triggered, approved (HITL) and backfilled what; DQ exceptions keep decision history |

| SQL Server login | Rights |
|---|---|
| `storefront` | DML on `dbo` business tables |
| `debezium` | `cdc_reader` role, `SELECT` on `dbo`, `VIEW DATABASE STATE` |
| `etl_read` | `SELECT` on `dbo` (reconciliation), used via pool `oltp_read` |
| `reverse_etl` | `INSERT/UPDATE` on `ops` schema only |
| `dba_admin` | setup and CDC enable (`seed_ecom_history`), never used by services |

## 4. CI/CD

```mermaid
flowchart LR
  PR["pull request"] --> LINT["lint<br/>ruff, sqlfluff, yamllint"]
  LINT --> UNIT["unit tests<br/>rules, timetables, features"]
  UNIT --> DAGT["DAG integrity test<br/>import, cycles, owners, tags"]
  DAGT --> DBTC["dbt build on a<br/>throwaway ClickHouse"]
  DBTC --> SCHEMA["Avro compatibility<br/>check vs registry"]
  SCHEMA --> IMG["build images<br/>airflow, stream apps, simulator"]
  IMG --> MERGE["merge to main"]
  MERGE --> DEPLOY["deploy<br/>compose locally, Helm in production"]
```

Branch protection: `main` needs green CI and one review. Each release is tagged so Airflow DAG
versions, image tags and dbt docs line up.

## 5. Environments

| | Local | Staging | Production |
|---|---|---|---|
| Runs on | Docker Compose profiles | single-node Kubernetes | Kubernetes cluster |
| Data | simulator, ~6 orders/min | simulator at campaign scale for load tests | real store |
| Kafka | 1 broker, RF 1 | 3 brokers | 3+ brokers, RF 3, tiered storage |
| ClickHouse | 1 node | 1 shard × 2 replicas | 2 shards × 2 replicas |
| Airflow executor | LocalExecutor | CeleryExecutor | Celery + Kubernetes (multiple executors) |

## 6. Runbooks (short form)

| Symptom | First checks | Fix |
|---|---|---|
| Freshness alert on all tables | Connect status, SQL Server Agent running, capture job | restart failed connector task; start Agent; watch lag fall |
| Freshness alert on one table | that table's capture instance, DLQ | schema change? follow the capture-instance runbook |
| DLQ not empty | error headers on the records | fix contract/code, replay with `tools/replay_dlq.py` |
| Completeness mismatch | which hour/table; bronze offset gaps | incremental snapshot of the table via `debezium_signal`; re-run recon |
| Consumer lag growing | app CPU/memory, partition skew | scale the app up to the partition count; check for a hot key |
| ClickHouse "too many parts" | insert batch size, merges | larger sink batches; run `clickhouse_maintenance` |
| Wrong numbers in gold after a release | dbt test results, model diff | revert, rebuild affected models; WAP keeps finance safe |
| Need to re-process a day | | Airflow backfill of the dbt and DQ DAGs for that date range |
| Disk full on Kafka (local) | topic sizes | lower retention on `events.web.v1`; production uses tiered storage |
| Stream apps restart many times a day (`_FENCED`, `SESSTMOUT` in the log) | Docker VM memory: `docker exec <any> cat /proc/pressure/memory`, `SwapFree` in `/proc/meminfo` | the broker stalled under memory pressure; stop the profiles you are not using (`apps`, `ml`, `ops`) |
| A DAG task runs old code after a change in `plugins/ecom` | the error names a function argument that the file on disk has | restart `airflow-scheduler` and `airflow-triggerer` (LocalExecutor tasks fork from the scheduler, which imported the plugins at start) |
| Grafana shows no datasources | Grafana log: `can't read datasource provisioning files ... cannot allocate memory` | the ClickHouse plugin is installed before start-up (`GF_PLUGINS_PREINSTALL_SYNC`); recreate Grafana when memory is free |
| Airflow sends no metrics to Prometheus | scheduler log: `Could not configure StatsClient` | `statsd-exporter` (profile `core` and `ops`) must be up before Airflow starts; restart the scheduler |

## 7. Capacity notes (local)

16 GB RAM, Docker gets ~7.8 GB by default. Set `[wsl2] memory=10GB` in `%USERPROFILE%\.wslconfig`,
stop both host SQL Server instances while the stack runs (the store database is in a container),
and run profiles as needed (`core` + `stream` daily, `ml` and `ops` on demand). See [01 · Deployment](01-architecture.md#7-deployment).

What a full day with every profile taught (16 GB laptop, Docker VM 7.6 GB, no `.wslconfig`):

- With `core + stream + apps + ml` the VM ran out of memory: 2 GB swap full, load ~90 on 12 CPUs,
  memory pressure "full" ~30 %. Kafka then stalled ~45 s at a time, DNS lookups inside Docker
  failed, and every stream app crashed 5 to 11 times. Run `apps` and `ml` only while you use them.
- ClickHouse's own system log tables were its busiest writers (`trace_log` alone: 13 M rows, 420 MB
  after a day). `clickhouse/config/low-memory.xml` turns them off and keeps `query_log` for 3 days.
- `rto-scorer`'s customer lookup used `FINAL` on `silver.orders` filtered by customer, which merges
  the whole table (it is sorted by `order_id`): 14 s per new customer under load. It now counts
  distinct order ids without `FINAL`.
