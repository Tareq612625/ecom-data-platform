#!/usr/bin/env python3
"""Provision Superset via its REST API, on the ClickHouse warehouse:

  * "E-commerce Analytics": the whole history (orders, GMV, daily trend, categories,
    status, payment, delivery, top customers). Order-level numbers come from
    staging.stg_orders (live over silver), line-level ones from gold.fact_order_line.
  * "Live Orders": today, refreshing every 10 seconds (gold live marts).

Every run REBUILDS (deletes the existing dashboard/charts/datasets by name first),
so editing this file and re-running `superset-provision` re-applies the design.
A chart that fails its fancy viz falls back to a table so the dashboard still builds.
It also removes the old DuckDB dashboard, which showed a fixed parquet snapshot.
"""

import json
import os
import sys
import time

import requests

BASE = os.environ.get("SUPERSET_URL", "http://superset:8088")
USER = os.environ.get("ADMIN_USERNAME", "admin")
PWD = os.environ.get("ADMIN_PASSWORD", "admin")
DASH_TITLE = "E-commerce Analytics"
DASH_SLUG = "ecom-analytics"
SCHEME = "d3Category20"  # vibrant categorical palette

# dashboard CSS — smaller KPI numbers + colorful, rounded, shadowed cards
DASH_CSS = """
[data-test="dashboard-component-chart-holder"]{border-radius:14px;box-shadow:0 2px 12px rgba(0,0,0,.08);overflow:hidden;}
.header-line, .big_number .header-line{font-weight:700 !important;}
.grid-row:first-of-type [data-test="dashboard-component-chart-holder"]:nth-of-type(1){background:linear-gradient(135deg,#e0c3fc,#8ec5fc);}
.grid-row:first-of-type [data-test="dashboard-component-chart-holder"]:nth-of-type(2){background:linear-gradient(135deg,#f6d365,#fda085);}
.grid-row:first-of-type [data-test="dashboard-component-chart-holder"]:nth-of-type(3){background:linear-gradient(135deg,#a1ffce,#faffd1);}
.grid-row:first-of-type .header-line{color:#222 !important;}
"""

s = requests.Session()


ORDERS = "staging.stg_orders"        # every order, live over silver
LINES = "gold.fact_order_line"       # order lines with category and customer keys (dbt, every 15 min)
DATASETS = [
    "hist_kpi", "hist_daily", "hist_category", "hist_status", "hist_payment", "hist_delivery",
    "hist_top_customers",
]
CHART_NAMES = [
    "Total Orders", "Total GMV (BDT)", "Average Order Value (BDT)", "Daily GMV",
    "GMV by Category", "Orders by Status", "Payment Methods", "Delivery Status", "Top 10 Customers",
]

# what earlier versions built on DuckDB over a fixed parquet snapshot; removed on every run
LEGACY_DATABASE = "DuckDB"
LEGACY_DATASETS = [
    "v_kpi_totals", "v_monthly_revenue", "v_revenue_by_category",
    "v_orders_by_status", "v_payment_split", "v_delivery_status", "v_top_customers",
]
LEGACY_CHARTS = ["Total Revenue", "Monthly Revenue", "Revenue by Category"]


# --------------------------------------------------------------------------- #
def wait_up():
    for _ in range(60):
        try:
            if s.get(f"{BASE}/health", timeout=5).ok:
                return
        except requests.RequestException:
            pass
        time.sleep(3)
    sys.exit("Superset did not become healthy in time")


def login():
    r = s.post(f"{BASE}/api/v1/security/login",
               json={"username": USER, "password": PWD, "provider": "db", "refresh": True},
               timeout=30)
    r.raise_for_status()
    s.headers.update({"Authorization": f"Bearer {r.json()['access_token']}"})
    c = s.get(f"{BASE}/api/v1/security/csrf_token/", timeout=30)
    c.raise_for_status()
    s.headers.update({"X-CSRFToken": c.json()["result"], "Referer": BASE})


def api(method, path, payload=None):
    r = s.request(method, f"{BASE}{path}", json=payload, timeout=120)
    if not r.ok:
        raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:300]}")
    return r.json() if r.text else {}


def find_id(resource, col, value):
    q = json.dumps({"filters": [{"col": col, "opr": "eq", "value": value}]})
    r = s.get(f"{BASE}/api/v1/{resource}/", params={"q": q}, timeout=60)
    if r.ok and r.json().get("count"):
        return r.json()["result"][0]["id"]
    return None


def delete_by_name(resource, col, names):
    """Delete every object whose `col` equals one of `names` (there may be several)."""
    for n in names:
        for _ in range(20):
            i = find_id(resource, col, n)
            if not i:
                break
            try:
                api("DELETE", f"/api/v1/{resource}/{i}")
            except Exception as e:  # noqa: BLE001
                print(f"   (couldn't delete {resource} {n}: {e})")
                break


# --------------------------------------------------------------------------- #
def dataset(db_id, name, sql, schema="gold", columns=None):
    ds_id = api("POST", "/api/v1/dataset/", {
        "database": db_id, "schema": schema, "table_name": name, "sql": sql,
    })["id"]
    if columns:
        # Superset learns a dataset's columns from a sample result; a query with no rows yet (no
        # stream-app output, no open exceptions) gives none and every chart on it fails. Declare them.
        existing = api("GET", f"/api/v1/dataset/{ds_id}")["result"]["columns"]
        have = {c["column_name"] for c in existing}
        missing = [c for c in columns if c not in have]
        if missing:
            api("PUT", f"/api/v1/dataset/{ds_id}", {"columns": [
                *({"id": c["id"], "column_name": c["column_name"]} for c in existing),
                *({"column_name": c} for c in missing),
            ]})
    return ds_id


def metric_sum(col):
    return {"expressionType": "SIMPLE", "column": {"column_name": col},
            "aggregate": "SUM", "label": f"SUM({col})", "hasCustomLabel": True}


def create_chart(name, viz, ds_id, form, qc):
    return api("POST", "/api/v1/chart/", {
        "slice_name": name, "viz_type": viz,
        "datasource_id": ds_id, "datasource_type": "table",
        "params": json.dumps(form), "query_context": json.dumps(qc),
    })["id"]


def big_number(ds_id, name, col, fmt=",.0f"):
    m = metric_sum(col)
    form = {"datasource": f"{ds_id}__table", "viz_type": "big_number_total",
            "metric": m, "y_axis_format": fmt,
            "header_font_size": 0.2, "subheader_font_size": 0.125}
    qc = {"datasource": {"id": ds_id, "type": "table"},
          "queries": [{"metrics": [m], "orderby": [], "row_limit": 0, "filters": []}],
          "result_format": "json", "result_type": "full", "form_data": form}
    return create_chart(name, "big_number_total", ds_id, form, qc)


def table_chart(ds_id, name, columns, sort_desc=None):
    """A raw table. ClickHouse doesn't keep a dataset's inner ORDER BY, so the chart sorts itself."""
    order = [[sort_desc, False]] if sort_desc else []
    form = {"datasource": f"{ds_id}__table", "viz_type": "table", "query_mode": "raw", "all_columns": columns,
            "order_by_cols": [json.dumps(o) for o in order], "row_limit": 1000}
    qc = {"datasource": {"id": ds_id, "type": "table"},
          "queries": [{"columns": columns, "metrics": [], "orderby": order, "row_limit": 1000, "filters": []}],
          "result_format": "json", "result_type": "full", "form_data": form}
    return create_chart(name, "table", ds_id, form, qc)


def pie(ds_id, name, dim_col, val_col):
    m = metric_sum(val_col)
    form = {"datasource": f"{ds_id}__table", "viz_type": "pie", "groupby": [dim_col],
            "metric": m, "row_limit": 100, "show_legend": True,
            "label_type": "key_percent", "number_format": ",.0f", "donut": True,
            "innerRadius": 45, "outerRadius": 78, "color_scheme": SCHEME,
            "show_labels": True, "label_line": True}
    qc = {"datasource": {"id": ds_id, "type": "table"},
          "queries": [{"columns": [dim_col], "metrics": [m], "orderby": [[m, False]],
                       "row_limit": 100, "filters": []}],
          "result_format": "json", "result_type": "full", "form_data": form}
    return create_chart(name, "pie", ds_id, form, qc)


def cartesian(viz, ds_id, name, x_col, val_col, sort_by_metric=True):
    """Bar/line chart with a generic x-axis."""
    m = metric_sum(val_col)
    orderby = [[m, False]] if sort_by_metric else [[x_col, True]]
    form = {"datasource": f"{ds_id}__table", "viz_type": viz, "x_axis": x_col,
            "metrics": [m], "groupby": [], "row_limit": 1000, "y_axis_format": ",.0f",
            "x_axis_sort_asc": True, "show_legend": False, "color_scheme": SCHEME,
            "rich_tooltip": True, "show_value": True, "only_total": True,
            "opacity": 0.7, "markerEnabled": True}
    qc = {"datasource": {"id": ds_id, "type": "table"},
          "queries": [{"columns": [x_col], "metrics": [m], "orderby": orderby,
                       "row_limit": 1000, "filters": [], "series_columns": []}],
          "result_format": "json", "result_type": "full", "form_data": form}
    return create_chart(name, viz, ds_id, form, qc)


def with_fallback(make, ds_id, name, table_cols):
    try:
        return make()
    except Exception as e:  # noqa: BLE001
        print(f"   ({name}: fancy viz failed -> table.  {e})")
        return table_chart(ds_id, name, table_cols)


# --------------------------------------------------------------------------- #
def build_history(db_id):
    """E-commerce Analytics: the whole history, from the warehouse (no fixed snapshot)."""
    charts = []  # (chart_id, width, height)
    not_cancelled = "order_status != 'cancelled'"

    # GMV = sum of order totals, as in the Live Orders dashboard
    kpi = dataset(db_id, "hist_kpi",
                  f"SELECT count() AS total_orders, sumIf(total_amount, {not_cancelled}) AS total_gmv, "
                  f"round(total_gmv / countIf({not_cancelled}), 2) AS avg_order_value FROM {ORDERS}",
                  columns=["total_orders", "total_gmv", "avg_order_value"])
    charts.append((big_number(kpi, "Total Orders", "total_orders"), 4, 22))
    charts.append((big_number(kpi, "Total GMV (BDT)", "total_gmv"), 4, 22))
    charts.append((big_number(kpi, "Average Order Value (BDT)", "avg_order_value", ",.2f"), 4, 22))

    daily = dataset(db_id, "hist_daily",
                    f"SELECT formatDateTime(toDate(toTimeZone(o.placed_at, 'Asia/Dhaka')), '%Y-%m-%d') AS day_bd, "
                    f"sumIf(o.total_amount, o.{not_cancelled}) AS gmv, count() AS orders "
                    f"FROM {ORDERS} AS o GROUP BY day_bd ORDER BY day_bd",
                    columns=["day_bd", "gmv", "orders"])
    charts.append((with_fallback(lambda: cartesian("echarts_area", daily, "Daily GMV", "day_bd", "gmv", False),
                                 daily, "Daily GMV", ["day_bd", "gmv", "orders"]), 6, 60))

    category = dataset(db_id, "hist_category",
                       f"SELECT p.top_category AS top_category, sumIf(f.net_amount, f.{not_cancelled}) AS gmv, "
                       f"count() AS order_lines FROM {LINES} AS f "
                       f"INNER JOIN gold.dim_product AS p ON p.sku_id = f.product_key "
                       f"GROUP BY p.top_category ORDER BY gmv DESC",
                       columns=["top_category", "gmv", "order_lines"])
    charts.append((with_fallback(lambda: cartesian("echarts_timeseries_bar", category, "GMV by Category",
                                                   "top_category", "gmv"),
                                 category, "GMV by Category", ["top_category", "gmv", "order_lines"]), 6, 60))

    status = dataset(db_id, "hist_status",
                     f"SELECT order_status AS status, count() AS orders FROM {ORDERS} GROUP BY order_status",
                     columns=["status", "orders"])
    charts.append((with_fallback(lambda: pie(status, "Orders by Status", "status", "orders"),
                                 status, "Orders by Status", ["status", "orders"]), 4, 60))

    payment = dataset(db_id, "hist_payment",
                      f"SELECT payment_method AS method, count() AS orders FROM {ORDERS} GROUP BY payment_method",
                      columns=["method", "orders"])
    charts.append((with_fallback(lambda: pie(payment, "Payment Methods", "method", "orders"),
                                 payment, "Payment Methods", ["method", "orders"]), 4, 60))

    delivery = dataset(db_id, "hist_delivery",
                       f"SELECT if(delivery_status = '', 'not shipped', delivery_status) AS delivery, "
                       f"uniqExact(order_id) AS orders FROM {LINES} GROUP BY delivery",
                       columns=["delivery", "orders"])
    charts.append((with_fallback(lambda: pie(delivery, "Delivery Status", "delivery", "orders"),
                                 delivery, "Delivery Status", ["delivery", "orders"]), 4, 60))

    top = dataset(db_id, "hist_top_customers",
                  f"SELECT f.customer_id AS customer, any(f.division) AS division, any(c.segment) AS segment, "
                  f"sumIf(f.net_amount, f.{not_cancelled}) AS spend, uniqExact(f.order_id) AS orders "
                  f"FROM {LINES} AS f LEFT JOIN gold.dim_customer AS c ON c.customer_sk = f.customer_sk "
                  f"GROUP BY f.customer_id ORDER BY spend DESC LIMIT 10",
                  columns=["customer", "division", "segment", "spend", "orders"])
    charts.append((table_chart(top, "Top 10 Customers", ["customer", "division", "segment", "spend", "orders"],
                               sort_desc="spend"),
                   12, 50))

    publish_dashboard(DASH_TITLE, DASH_SLUG, charts, refresh=300, css=DASH_CSS)


def publish_dashboard(title, slug, charts, refresh=0, css=""):
    """Lay charts out in 12-column rows, create the dashboard, attach the charts."""
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}},
    }
    used, ridx, row = 0, 0, None
    for i, (cid, w, h) in enumerate(charts):
        if row is None or used + w > 12:
            ridx += 1
            row = f"ROW-{ridx}"
            position[row] = {"type": "ROW", "id": row, "children": [],
                             "meta": {"background": "BACKGROUND_TRANSPARENT"},
                             "parents": ["ROOT_ID", "GRID_ID"]}
            position["GRID_ID"]["children"].append(row)
            used = 0
        comp = f"CHART-{i}"
        position[comp] = {"type": "CHART", "id": comp, "children": [],
                          "meta": {"chartId": cid, "width": w, "height": h},
                          "parents": ["ROOT_ID", "GRID_ID", row]}
        position[row]["children"].append(comp)
        used += w

    meta = {
        "color_scheme": SCHEME,
        "refresh_frequency": refresh,
        "expanded_slices": {},
        "label_colors": {},
        "shared_label_colors": {},
        "cross_filters_enabled": True,  # click a chart -> filters the whole dashboard
        "global_chart_configuration": {
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
            "chartsInScope": [cid for cid, _, _ in charts],
        },
        "default_filters": "{}",
    }
    dash = api("POST", "/api/v1/dashboard/", {
        "dashboard_title": title, "slug": slug, "published": True,
        "position_json": json.dumps(position), "json_metadata": json.dumps(meta),
        "css": css,
    })
    for cid, _, _ in charts:
        try:
            api("PUT", f"/api/v1/chart/{cid}", {"dashboards": [dash["id"]]})
        except Exception as e:  # noqa: BLE001
            print(f"   (link chart {cid}: {e})")
    print(f"dashboard built -> {BASE}/superset/dashboard/{slug}/")


# --------------------------------------------------------------------------- #
# Live Orders: ClickHouse gold views, refreshed every 10 seconds
LIVE_TITLE, LIVE_SLUG = "Live Orders", "live-orders"
LIVE_DATASETS = ["live_kpi_today", "live_orders_per_minute", "live_gateway_health", "live_orders_by_status",
                 "live_cod_call_list", "live_trending", "live_dq_open"]
LIVE_CHARTS = ["Orders Today", "GMV Today (BDT)", "Avg Order Value", "Orders per Minute",
               "Payment Failure Rate by Gateway", "Orders by Status (live)", "COD Orders to Call",
               "Trending Now", "Open Data-Quality Exceptions"]


def ensure_clickhouse():
    existing = find_id("database", "database_name", "ClickHouse")
    if existing:
        return existing
    password = os.environ.get("CLICKHOUSE_BI_PASSWORD", "")
    return api("POST", "/api/v1/database/", {
        "database_name": "ClickHouse",
        "sqlalchemy_uri": f"clickhousedb://bi:{password}@clickhouse:8123/gold",
        "expose_in_sqllab": True,
    })["id"]


def build_live(db_id):
    charts = []
    kpi = dataset(db_id, "live_kpi_today",
                  "SELECT orders_today, gmv_today, aov_today, orders_same_time_last_week FROM gold.kpi_today",
                  schema="gold", columns=["orders_today", "gmv_today", "aov_today", "orders_same_time_last_week"])
    charts.append((big_number(kpi, "Orders Today", "orders_today"), 4, 22))
    charts.append((big_number(kpi, "GMV Today (BDT)", "gmv_today"), 4, 22))
    charts.append((big_number(kpi, "Avg Order Value", "aov_today", ",.2f"), 4, 22))

    # ClickHouse lets WHERE see SELECT aliases, so the label must not reuse the column name `minute`;
    # group and sort by the timestamp itself so the axis stays in order across midnight
    per_minute = dataset(db_id, "live_orders_per_minute",
                         "SELECT formatDateTime(toTimeZone(s.minute, 'Asia/Dhaka'), '%H:%i') AS time_bd, "
                         "sum(s.orders) AS orders, sum(s.gmv) AS gmv FROM gold.sales_live AS s "
                         "WHERE s.minute >= now() - INTERVAL 3 HOUR GROUP BY s.minute ORDER BY s.minute", schema="gold",
                         columns=["time_bd", "orders", "gmv"])
    charts.append((with_fallback(lambda: cartesian("echarts_area", per_minute, "Orders per Minute", "time_bd",
                                                   "orders", False),
                                 per_minute, "Orders per Minute", ["time_bd", "orders", "gmv"]), 8, 55))

    gateway = dataset(db_id, "live_gateway_health",
                      "SELECT gateway, sum(failures) / sum(attempts) * 100 AS failure_pct "
                      "FROM gold.payment_gateway_health WHERE bucket >= now() - INTERVAL 30 MINUTE GROUP BY gateway",
                      schema="gold", columns=["gateway", "failure_pct"])
    charts.append((with_fallback(lambda: cartesian("echarts_timeseries_bar", gateway,
                                                   "Payment Failure Rate by Gateway", "gateway", "failure_pct"),
                                 gateway, "Payment Failure Rate by Gateway", ["gateway", "failure_pct"]), 4, 55))

    status = dataset(db_id, "live_orders_by_status",
                     "SELECT status AS order_status, count() AS orders FROM silver.orders FINAL "
                     "WHERE _is_deleted = 0 AND placed_at >= now() - INTERVAL 1 DAY GROUP BY status", schema="gold",
                     columns=["order_status", "orders"])
    charts.append((with_fallback(lambda: pie(status, "Orders by Status (live)", "order_status", "orders"),
                                 status, "Orders by Status (live)", ["order_status", "orders"]), 4, 55))

    cod = dataset(db_id, "live_cod_call_list",
                  "SELECT order_number, order_total, risk_score, top_reasons FROM gold.cod_call_list LIMIT 50",
                  schema="gold", columns=["order_number", "order_total", "risk_score", "top_reasons"])
    charts.append((table_chart(cod, "COD Orders to Call", ["order_number", "order_total", "risk_score",
                                                           "top_reasons"], sort_desc="risk_score"), 8, 55))

    trending = dataset(db_id, "live_trending",
                       "SELECT title, top_category, peak_ratio, peak_score FROM gold.trending_now "
                       "ORDER BY peak_ratio DESC LIMIT 20", schema="gold",
                       columns=["title", "top_category", "peak_ratio", "peak_score"])
    charts.append((table_chart(trending, "Trending Now", ["title", "top_category", "peak_ratio", "peak_score"],
                               sort_desc="peak_ratio"), 6, 50))

    dq = dataset(db_id, "live_dq_open",
                 "SELECT rule_id, severity, count() AS open, sum(money_at_risk) AS bdt_at_risk "
                 "FROM dq.exceptions FINAL WHERE status IN ('open', 'investigating', 'awaiting_approval') "
                 "GROUP BY rule_id, severity ORDER BY severity, open DESC", schema="gold",
                 columns=["rule_id", "severity", "open", "bdt_at_risk"])
    charts.append((table_chart(dq, "Open Data-Quality Exceptions", ["rule_id", "severity", "open", "bdt_at_risk"],
                               sort_desc="open"),
                   6, 50))

    publish_dashboard(LIVE_TITLE, LIVE_SLUG, charts, refresh=10)


def main():
    wait_up()
    login()
    print("removing the previous dashboards, charts and datasets ...")
    delete_by_name("dashboard", "slug", [DASH_SLUG, LIVE_SLUG])
    delete_by_name("chart", "slice_name", CHART_NAMES + LIVE_CHARTS + LEGACY_CHARTS)
    delete_by_name("dataset", "table_name", DATASETS + LIVE_DATASETS + LEGACY_DATASETS)
    delete_by_name("database", "database_name", [LEGACY_DATABASE])
    db_id = ensure_clickhouse()
    for name, build_dashboard in (("E-commerce Analytics", build_history), ("Live Orders", build_live)):
        try:
            build_dashboard(db_id)
        except Exception as e:  # noqa: BLE001 - one dashboard failing must not stop the other
            print(f"{name} skipped (is ClickHouse up and seeded?): {e}")
    print("provisioning complete")


if __name__ == "__main__":
    main()
