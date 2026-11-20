# Dashboards: Apache Superset on ClickHouse

Two dashboards over the warehouse, built by the `superset-provision` one-shot (`provision.py`):

| Dashboard | Data | Refresh |
|---|---|---|
| **E-commerce Analytics** (`/superset/dashboard/ecom-analytics/`) | whole history: orders and GMV from `staging.stg_orders` (live over silver), lines from `gold.fact_order_line` | 5 min |
| **Live Orders** (`/superset/dashboard/live-orders/`) | today: gold live marts (orders per minute, gateway failures, COD call list, trending, open DQ exceptions) | 10 s |

## Run it

Part of the root platform (profile `core`). The dashboards need data in ClickHouse: seed the store
(`seed_ecom_history`) and let `dbt_build_core` run once. Then:

```bash
docker compose up -d superset superset-provision
```

Open http://localhost:8088 (admin / admin) → *Dashboards*.

## Re-provision

Each run deletes the dashboards, charts and datasets it owns (matched by name) and rebuilds them,
so editing `provision.py` and re-running applies the change:

```bash
docker compose up -d superset-provision
docker logs ecom-superset-provision
```

A chart whose visualization fails to build falls back to a table, so the dashboard still appears.

## Troubleshooting

- **Provision failed:** `docker logs ecom-superset-provision`. It waits for Superset's health
  check and needs ClickHouse reachable as `clickhouse:8123` with the `bi` user.
- **Empty charts:** the store has not been seeded, or `dbt_build_core` has not run yet
  (`SELECT count() FROM gold.fact_order_line` in ClickHouse).
