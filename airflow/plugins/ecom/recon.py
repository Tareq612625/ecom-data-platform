"""Reconciliation logic (docs/05-data-quality.md §4). All matching runs inside ClickHouse."""

from __future__ import annotations

import csv
import logging
from pathlib import Path
from typing import Any

from ecom.dq import bdt, record, rule_by_id, utcnow

log = logging.getLogger(__name__)

LANDING = Path("/opt/airflow/data/landing")

# --------------------------------------------------------------------------- partner files
SETTLEMENT_COLUMNS = ["gateway", "settlement_date", "gateway_txn_id", "order_ref", "type", "amount", "fee",
                      "net_amount", "occurred_at", "source_file"]
REMITTANCE_COLUMNS = ["courier", "remittance_date", "tracking_no", "cod_amount", "remitted_amount", "delivered_at",
                      "source_file"]


def new_files(client, landing: Path = LANDING) -> list[dict[str, str]]:
    loaded = {row[0] for row in client.query("SELECT path FROM ext.loaded_files FINAL").result_rows}
    files = []
    for kind in ("settlements", "remittances"):
        for path in sorted((landing / kind).glob("*/*.csv")):
            if str(path) not in loaded:
                files.append({"path": str(path), "kind": kind})
    return files


TABLES = {"settlements": ("gateway_settlements", SETTLEMENT_COLUMNS),
          "remittances": ("courier_remittances", REMITTANCE_COLUMNS)}
BATCH_SIZE = 50  # files per mapped task


def batches(files: list[dict[str, str]], size: int = BATCH_SIZE) -> list[list[dict[str, str]]]:
    """Group new files into mapped-task batches. One task per file cost more in task start-up than in
    loading (a fresh seed lands ~90 days x 6 partners = 500+ small files)."""
    return [files[i:i + size] for i in range(0, len(files), size)]


def parse_file(path: str, kind: str) -> list[list[Any]]:
    from datetime import date, datetime

    file = Path(path)
    partner = file.parent.name
    with file.open(encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    if kind == "settlements":
        return [[partner, date.fromisoformat(r["settlement_date"]), r["gateway_txn_id"], r["order_ref"], r["type"],
                 bdt(r["amount"]), bdt(r["fee"]), bdt(r["net_amount"]), datetime.fromisoformat(r["occurred_at"]),
                 str(file)] for r in rows]
    return [[partner, date.fromisoformat(r["remittance_date"]), r["tracking_no"], bdt(r["cod_amount"]),
             bdt(r["remitted_amount"]), datetime.fromisoformat(r["delivered_at"]), str(file)] for r in rows]


def load_files(client, files: list[dict[str, str]]) -> int:
    """Load a batch of partner files: one insert per target table, then mark the files loaded.

    The files are marked after their rows are in, so a failed batch is retried whole; the target
    tables are ReplacingMergeTree on the partner's own keys, so a retry does not double-count."""
    data: dict[str, list[list[Any]]] = {kind: [] for kind in TABLES}
    loaded = []
    for f in files:
        rows = parse_file(f["path"], f["kind"])
        data[f["kind"]].extend(rows)
        loaded.append([str(f["path"]), f["kind"], len(rows)])
    for kind, rows in data.items():
        if rows:
            table, columns = TABLES[kind]
            client.insert(table, rows, column_names=columns, database="ext")
    if loaded:
        client.insert("loaded_files", loaded, column_names=["path", "kind", "rows"], database="ext")
    return sum(row[2] for row in loaded)


def load_file(client, path: str, kind: str) -> int:
    return load_files(client, [{"path": path, "kind": kind}])


# --------------------------------------------------------------------------- payments: three-way match
SETTLEMENT_MATCH_SQL = """
INSERT INTO dq.settlement_match
    (match_date, gateway, outcome, gateway_txn_id, order_number, order_id, store_amount, settled_amount, checked_at)
WITH
store AS (
    SELECT p.gateway_txn_id AS txn, p.method AS gateway, o.order_number AS order_number, p.order_id AS order_id,
           p.amount AS amount, p.captured_at AS captured_at, o.status AS order_status
    FROM silver.payments AS p FINAL
    INNER JOIN silver.orders AS o FINAL ON o.order_id = p.order_id
    WHERE p._is_deleted = 0 AND p.method != 'cod' AND p.gateway_txn_id IS NOT NULL
      AND p.captured_at >= now() - INTERVAL {days:UInt16} DAY
),
settled AS (
    SELECT gateway_txn_id AS txn, gateway, order_ref, amount, occurred_at
    FROM ext.gateway_settlements FINAL
    WHERE type = 'capture' AND occurred_at >= now() - INTERVAL {days:UInt16} DAY
),
refunded AS (
    SELECT DISTINCT p.order_id AS order_id
    FROM silver.refunds AS r FINAL
    INNER JOIN silver.payments AS p FINAL ON p.payment_id = r.payment_id
    WHERE r._is_deleted = 0 AND r.status = 'completed'
),
coverage AS (SELECT max(occurred_at) AS until FROM ext.gateway_settlements),
orders_by_number AS (SELECT order_number, order_id FROM silver.orders FINAL WHERE _is_deleted = 0)
SELECT
    toDate(toTimeZone(coalesce(s.captured_at, t.occurred_at), 'Asia/Dhaka')) AS match_date,
    coalesce(s.gateway, t.gateway) AS gateway,
    multiIf(
        s.txn IS NULL, 'E1_missing_in_store',
        t.txn IS NULL AND s.captured_at < (SELECT until FROM coverage) - INTERVAL 2 DAY, 'E2_not_settled',
        t.txn IS NULL, 'pending',
        abs(s.amount - t.amount) > 0.01, 'E3_amount_mismatch',
        s.order_status = 'cancelled' AND s.order_id NOT IN (SELECT order_id FROM refunded), 'E5_cancelled_not_refunded',
        'M1_matched'
    ) AS outcome,
    coalesce(s.txn, t.txn) AS gateway_txn_id,
    coalesce(s.order_number, t.order_ref) AS order_number,
    coalesce(s.order_id, ob.order_id) AS order_id,
    s.amount AS store_amount,
    t.amount AS settled_amount,
    now64(3) AS checked_at
FROM store AS s
FULL OUTER JOIN settled AS t ON t.txn = s.txn
LEFT JOIN orders_by_number AS ob ON ob.order_number = coalesce(s.order_number, t.order_ref)
SETTINGS join_use_nulls = 1
"""

SETTLEMENT_RULES = {"E1_missing_in_store": "DQ-003", "E2_not_settled": "E2", "E3_amount_mismatch": "DQ-009",
                    "E5_cancelled_not_refunded": "DQ-006"}


def match_settlements(client, days: int = 10) -> dict[str, Any]:
    client.command(SETTLEMENT_MATCH_SQL, parameters={"days": days})
    latest = client.query("""
        SELECT outcome, gateway_txn_id, order_id, toFloat64(ifNull(settled_amount, store_amount)) AS amount
        FROM dq.settlement_match FINAL
        WHERE checked_at >= now() - INTERVAL 10 MINUTE
    """).result_rows
    outcomes: dict[str, int] = {}
    findings: dict[str, list[dict[str, Any]]] = {rule: [] for rule in set(SETTLEMENT_RULES.values())}
    for outcome, txn, order_id, amount in latest:
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
        if outcome in SETTLEMENT_RULES:
            findings[SETTLEMENT_RULES[outcome]].append(
                {"ref": txn, "order_id": order_id, "amount": amount, "detail": outcome})
    # DQ-006 and DQ-009 also run as warehouse rules; record only the recon-owned ones here
    summaries = [record(rule_by_id(rule), rows, client=client) for rule, rows in findings.items()
                 if rule in ("DQ-003", "E2")]
    return {"outcomes": outcomes, "rules": summaries}


# --------------------------------------------------------------------------- COD remittance
REMITTANCE_MATCH_SQL = """
INSERT INTO dq.remittance_match
    (tracking_no, courier, outcome, order_id, cod_amount, remitted_amount, delivered_at, checked_at)
WITH
delivered AS (
    SELECT s.tracking_no AS tracking_no, c.name AS courier, s.order_id AS order_id, s.cod_amount AS cod_amount,
           s.delivered_at AS delivered_at
    FROM silver.shipments AS s FINAL
    INNER JOIN silver.couriers AS c FINAL ON c.courier_id = s.courier_id
    WHERE s._is_deleted = 0 AND s.cod_amount > 0 AND s.status = 'delivered'
      AND s.delivered_at >= now() - INTERVAL 30 DAY
),
remitted AS (
    SELECT tracking_no, sum(remitted_amount) AS remitted_amount
    FROM ext.courier_remittances FINAL
    GROUP BY tracking_no
),
coverage AS (SELECT max(remittance_date) AS until FROM ext.courier_remittances)
SELECT
    d.tracking_no,
    d.courier,
    multiIf(
        r.tracking_no IS NULL AND toDate(d.delivered_at) <= (SELECT until FROM coverage) - 7, 'overdue',
        r.tracking_no IS NULL, 'pending',
        r.remitted_amount + 0.01 < d.cod_amount, 'short_paid',
        'remitted'
    ) AS outcome,
    d.order_id,
    d.cod_amount,
    r.remitted_amount,
    d.delivered_at,
    now64(3)
FROM delivered AS d
LEFT JOIN remitted AS r ON r.tracking_no = d.tracking_no
SETTINGS join_use_nulls = 1
"""


def match_remittances(client) -> dict[str, Any]:
    client.command(REMITTANCE_MATCH_SQL)
    latest = client.query("""
        SELECT outcome, tracking_no, order_id, toFloat64(cod_amount - ifNull(remitted_amount, 0)) AS amount
        FROM dq.remittance_match FINAL
        WHERE checked_at >= now() - INTERVAL 10 MINUTE
    """).result_rows
    outcomes: dict[str, int] = {}
    rows = []
    for outcome, tracking, order_id, amount in latest:
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
        if outcome in ("overdue", "short_paid"):
            rows.append({"ref": tracking, "order_id": order_id, "amount": amount, "detail": outcome})
    return {"outcomes": outcomes, "rule": record(rule_by_id("DQ-005"), rows, client=client)}


# --------------------------------------------------------------------------- completeness (store vs warehouse)
# table -> money/quantity column compared besides the row count (None: count only)
COMPLETENESS_TABLES: dict[str, str | None] = {
    "orders": "total_amount",
    "order_items": "line_total",
    "order_status_history": None,
    "payments": "amount",
    "payment_attempts": None,
    "refunds": "amount",
    "shipments": "cod_amount",
    "shipment_events": None,
    "returns": None,
    "reviews": None,
    "inventory_movements": "qty_delta",
}


def compare_hour(table: str, start, end, mssql_hook, client) -> dict[str, Any]:
    amount = COMPLETENESS_TABLES[table]
    amount_sql = f"CAST(SUM({amount}) AS DECIMAL(18, 2))" if amount else "0"
    src_rows, src_amount = mssql_hook.get_first(
        f"SELECT COUNT_BIG(*), COALESCE({amount_sql}, 0) FROM dbo.{table} WITH (NOLOCK) "
        "WHERE created_at >= %s AND created_at < %s", parameters=(start, end))
    wh_amount_sql = f"sum({amount})" if amount else "0"
    wh_rows, wh_amount = client.query(
        f"SELECT count(), toDecimal128({wh_amount_sql}, 2) FROM silver.{table} FINAL "
        "WHERE _is_deleted = 0 AND created_at >= {s:DateTime64(3)} AND created_at < {e:DateTime64(3)}",
        parameters={"s": start, "e": end},
    ).result_rows[0]
    matched = int(src_rows) == int(wh_rows) and abs(float(src_amount) - float(wh_amount)) < 0.01
    client.insert("completeness", [[utcnow(), start, table, int(src_rows), int(wh_rows), bdt(src_amount),
                                    bdt(wh_amount), matched]],
                  column_names=["checked_at", "hour_start", "table_name", "source_rows", "warehouse_rows",
                                "source_amount", "warehouse_amount", "matched"], database="dq")
    return {"table": table, "hour": str(start), "source_rows": int(src_rows), "warehouse_rows": int(wh_rows),
            "source_amount": float(src_amount), "warehouse_amount": float(wh_amount), "matched": matched}
