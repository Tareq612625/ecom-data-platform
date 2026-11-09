"""One-shot pipeline bootstrap, run by the `airflow-bootstrap` compose service.

Goal: after `docker compose up`, the parquet star schema exists, so Superset has
data to show. Safe to run on every start:

  1. data/star_schema/fact_sales/*.parquet exists  -> nothing to do, exit 0
  2. SQL Server source tables missing or empty      -> run generate_ecom_orders
  3. run build_ecom_star_schema                     -> writes data/star_schema/

generate_ecom_orders drops and reloads the source tables, so this script only runs
it when they are missing: existing SQL Server data is never overwritten from here.
DAGs are triggered through the Airflow REST API (so they run on the normal
scheduler/worker and show up in the UI), and the script waits for each run.

Exit code 0 = data ready. Non-zero = something failed; the message says what.
"""

from __future__ import annotations

import glob
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

API = os.environ.get("AIRFLOW_API_URL", "http://airflow-apiserver:8080").rstrip("/")
USER = os.environ.get("AIRFLOW_ADMIN_USER", "admin")
PASSWORD = os.environ.get("AIRFLOW_ADMIN_PASSWORD", "admin")

FACT_GLOB = "/opt/airflow/data/star_schema/fact_sales/*.parquet"
SOURCE_TABLES = [
    "categories", "customers", "items", "addresses",
    "orders", "order_items", "order_payments", "deliveries",
]
DAG_REGISTER_TIMEOUT_S = 5 * 60   # dag-processor must parse the DAG first
RUN_TIMEOUT_S = 30 * 60
POLL_S = 10

_token: str | None = None


def log(msg: str) -> None:
    print(f"[bootstrap] {msg}", flush=True)


# --------------------------------------------------------------------------- #
# SQL Server check (reads the same connection the DAGs use)
# --------------------------------------------------------------------------- #
def source_tables_loaded() -> bool:
    """True if all source tables exist in the target database and orders has rows."""
    from sqlalchemy import create_engine
    from sqlalchemy.engine import URL

    conn = json.loads(os.environ["AIRFLOW_CONN_MSSQL_LOCAL"])
    db = conn["schema"]
    engine = create_engine(
        URL.create(
            "mssql+pymssql",
            username=conn["login"],
            password=conn["password"],
            host=conn["host"],
            port=int(conn.get("port") or 1433),
            database="master",
        )
    )
    try:
        with engine.connect() as cur:
            if cur.exec_driver_sql(f"SELECT DB_ID(N'{db}')").scalar() is None:
                return False
            names = ", ".join(f"N'{t}'" for t in SOURCE_TABLES)
            found = cur.exec_driver_sql(
                f"SELECT COUNT(*) FROM [{db}].sys.tables WHERE name IN ({names})"
            ).scalar()
            if found < len(SOURCE_TABLES):
                return False
            return cur.exec_driver_sql(f"SELECT COUNT(*) FROM [{db}].dbo.orders").scalar() > 0
    finally:
        engine.dispose()


# --------------------------------------------------------------------------- #
# Airflow REST API (v2, JWT auth)
# --------------------------------------------------------------------------- #
def request(method: str, path: str, body: dict | None = None, auth: bool = True) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{API}{path}", data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if auth:
        req.add_header("Authorization", f"Bearer {token()}")
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
    return json.loads(raw) if raw else {}


def token() -> str:
    global _token
    if _token is None:
        _token = request(
            "POST", "/auth/token", {"username": USER, "password": PASSWORD}, auth=False
        )["access_token"]
    return _token


def wait_for_dag(dag_id: str) -> None:
    deadline = time.monotonic() + DAG_REGISTER_TIMEOUT_S
    while True:
        try:
            request("GET", f"/api/v2/dags/{dag_id}")
            return
        except urllib.error.HTTPError as exc:
            if exc.code != 404 or time.monotonic() > deadline:
                raise
        log(f"waiting for {dag_id} to be parsed by the dag-processor ...")
        time.sleep(POLL_S)


def run_dag(dag_id: str) -> None:
    wait_for_dag(dag_id)
    request("PATCH", f"/api/v2/dags/{dag_id}", {"is_paused": False})
    run = request("POST", f"/api/v2/dags/{dag_id}/dagRuns", {"logical_date": None, "conf": {}})
    run_id = run["dag_run_id"]
    log(f"triggered {dag_id} ({run_id})")

    run_path = f"/api/v2/dags/{dag_id}/dagRuns/{urllib.parse.quote(run_id, safe='')}"
    deadline = time.monotonic() + RUN_TIMEOUT_S
    state = run.get("state")
    while state not in ("success", "failed") and time.monotonic() < deadline:
        time.sleep(POLL_S)
        state = request("GET", run_path)["state"]
        log(f"{dag_id}: {state}")

    if state != "success":
        sys.exit(
            f"[bootstrap] {dag_id} run {run_id} ended as {state!r} — "
            "open the Airflow UI (http://localhost:8080) and check its task log."
        )
    log(f"{dag_id} succeeded")


# --------------------------------------------------------------------------- #
def main() -> None:
    if glob.glob(FACT_GLOB):
        log("star schema already present in data/star_schema — nothing to do")
        return

    log("no star schema yet — seeding the pipeline")
    try:
        loaded = source_tables_loaded()
    except Exception as exc:  # noqa: BLE001
        sys.exit(
            f"[bootstrap] can't reach SQL Server: {exc}\n"
            "Is SQL Server running on the Windows host and listening on TCP 1433?"
        )

    if loaded:
        log("SQL Server source tables already loaded — skipping generate_ecom_orders")
    else:
        run_dag("generate_ecom_orders")
    run_dag("build_ecom_star_schema")
    log("star schema ready")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.HTTPError as exc:
        sys.exit(f"[bootstrap] Airflow API error {exc.code} on {exc.url}: {exc.read()[:300]!r}")
