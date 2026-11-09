# E-commerce Analytics — Apache Superset (+ DuckDB)

A Superset dashboard over the **parquet star schema** produced by the
`build_ecom_star_schema` Airflow DAG (`data/star_schema/`).

**No Trino** — DuckDB runs inside Superset and reads the parquet directly via
`read_parquet()`. One compose file, reads `../data/star_schema` read-only, works with
either the flat-file or subdirectory parquet layout.

## Prerequisite
Run the Airflow DAGs so the parquet exists:
1. `generate_ecom_orders`     → relational data into SQL Server
2. `build_ecom_star_schema`   → parquet star schema in `data/star_schema/`

> This machine is memory-constrained — stop the Airflow stack while viewing the dashboard
> (not needed once the parquet is written):
> `docker compose -f airflow/docker-compose.yaml stop`

## Run it
From the project root:
```bash
docker compose -f superset/docker-compose.yaml up -d --build
```
| Service | Role |
|---|---|
| `superset` | BI web app (admin/admin), DuckDB engine bundled |
| `superset-provision` | one-shot: creates the DuckDB connection, datasets, charts and the **dashboard** |

Once the provision one-shot finishes, open:
- **http://localhost:8088** (admin / admin) → *Dashboards* → **E-commerce Analytics**
  (direct: http://localhost:8088/superset/dashboard/ecom-analytics/)

DuckDB connection: `duckdb:///:memory:`; datasets are virtual SQL over
`read_parquet('/data/...')`.

## Dashboard contents
KPI tiles (total revenue, total orders, avg order value) + monthly revenue, revenue by
category, orders by status, payment methods, delivery status, top-10 customers.

## Re-provision after new data
Each run deletes the dashboard, charts and datasets it created (matched by name) and
rebuilds them, so re-running it re-applies `provision.py`:
```bash
docker compose -f superset/docker-compose.yaml up -d superset-provision
```

## Troubleshooting
- **Empty / provision failed** — `docker logs ecom-superset-provision`. The Superset REST API
  shape can vary across versions. Manual fallback: *Settings → Database Connections → + Database*
  with URI `duckdb:///:memory:`, then *SQL Lab* →
  `SELECT * FROM read_parquet('/data/fact_sales/*.parquet') LIMIT 10` → *Save dataset* → chart.
- **No data** — make sure both Airflow DAGs ran and `data/star_schema/.../*.parquet` exist.

## Stop / clean up
```bash
docker compose -f superset/docker-compose.yaml down       # add -v to drop volumes
```
