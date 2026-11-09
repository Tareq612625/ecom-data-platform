"""Reverse ETL: put warehouse decisions back into the store (SQL Server schema `ops`).

Uses the `oltp_reverse_etl` connection, whose login can only write `ops`. Every write is an
idempotent MERGE keyed on the business key, so re-runs never duplicate rows.
"""

from __future__ import annotations

from typing import Any

from ecom.dq import utcnow

CONN_ID = "oltp_reverse_etl"


def _hook():
    from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

    return MsSqlHook(mssql_conn_id=CONN_ID)


MERGE_RISK = """
MERGE ops.order_risk_flags AS t
USING (SELECT %s AS order_id, %s AS risk_score, %s AS model_version, %s AS reason, %s AS flagged_at) AS s
ON t.order_id = s.order_id
WHEN MATCHED AND t.action_status = 'open' THEN
    UPDATE SET risk_score = s.risk_score, model_version = s.model_version, reason = s.reason
WHEN NOT MATCHED THEN
    INSERT (order_id, risk_score, model_version, reason, action_status, flagged_at)
    VALUES (s.order_id, s.risk_score, s.model_version, s.reason, 'open', s.flagged_at);
"""

MERGE_EXCEPTION = """
MERGE ops.dq_exceptions AS t
USING (SELECT %s AS exception_id, %s AS rule_id, %s AS severity, %s AS order_id, %s AS status,
              %s AS money_at_risk, %s AS detail, %s AS opened_at, %s AS updated_at) AS s
ON t.exception_id = s.exception_id
WHEN MATCHED THEN UPDATE SET status = s.status, money_at_risk = s.money_at_risk, detail = s.detail,
                             updated_at = s.updated_at
WHEN NOT MATCHED THEN
    INSERT (exception_id, rule_id, severity, order_id, status, money_at_risk, detail, opened_at, updated_at)
    VALUES (s.exception_id, s.rule_id, s.severity, s.order_id, s.status, s.money_at_risk, s.detail,
            s.opened_at, s.updated_at);
"""


def push_order_risk(rows: list[tuple]) -> int:
    """rows: (order_id, risk_score, model_version, reason)."""
    hook, now = _hook(), utcnow()
    with hook.get_conn() as conn:
        cur = conn.cursor()
        for order_id, score, version, reason in rows:
            cur.execute(MERGE_RISK, (int(order_id), round(float(score), 4), str(version)[:40], str(reason)[:200], now))
        conn.commit()
    return len(rows)


def replace_restock(rows: list[tuple]) -> int:
    """rows: (sku_id, warehouse_id, recommended_qty, days_of_cover, forecast_daily_units). Replaces the list."""
    hook, now = _hook(), utcnow()
    with hook.get_conn() as conn:
        cur = conn.cursor()
        cur.execute("DELETE FROM ops.restock_recommendations")
        for sku, wh, qty, cover, daily in rows:
            cur.execute(
                "INSERT INTO ops.restock_recommendations "
                "(sku_id, warehouse_id, recommended_qty, days_of_cover, forecast_daily_units, generated_at) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                (int(sku), int(wh), int(qty), round(min(float(cover), 999999), 2), round(float(daily), 2), now))
        conn.commit()
    return len(rows)


def push_exceptions(rows: list[tuple]) -> int:
    """rows: (exception_id, rule_id, severity, order_id, status, money_at_risk, detail, opened_at)."""
    hook, now = _hook(), utcnow()
    with hook.get_conn() as conn:
        cur = conn.cursor()
        for exception_id, rule, severity, order_id, status, money, detail, opened in rows:
            cur.execute(MERGE_EXCEPTION, (exception_id[:64], rule, severity,
                                          int(order_id) if order_id is not None else None, status,
                                          round(float(money or 0), 2), str(detail)[:1000], opened, now))
        conn.commit()
    return len(rows)


def upsert_exception_action(case: dict[str, Any], action: str) -> None:
    """Record a decision taken in Airflow (e.g. refund_requested) so store tooling can act on it."""
    push_exceptions([(case["exception_id"], case["rule_id"], case.get("severity", "P1"), case.get("order_id"),
                      action, case.get("amount") or 0, case.get("detail", ""), utcnow())])
