"""Data-quality engine (docs/05-data-quality.md).

Rules are YAML in include/dq_rules/. A warehouse rule's SQL returns one row per violation with
the columns `ref` (unique key of the finding), `order_id`, `amount` (money at risk, BDT) and
`detail`. Each run writes one row to dq.rule_results and keeps dq.exceptions in step:
new findings open, recurring ones refresh `last_seen`, findings that disappear auto-resolve.
"""

from __future__ import annotations

import json
import logging
import os
import re
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

RULES_DIR = Path(os.environ.get("ECOM_DQ_RULES_DIR", "/opt/airflow/include/dq_rules"))
MAX_ROWS = 1000
OPEN_STATES = ("open", "investigating", "awaiting_approval")
SEVERITIES = ("P1", "P2", "P3")
LAYERS = ("warehouse", "stream", "recon", "pipeline")
REQUIRED = ("id", "name", "severity", "owner", "layer", "description")
EXCEPTION_COLUMNS = ["exception_id", "rule_id", "severity", "ref", "order_id", "money_at_risk", "detail",
                     "status", "first_seen", "last_seen", "resolved_at", "resolution", "updated_at"]


def utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def bdt(value: Any) -> Decimal:
    """Money as Decimal(…, 2) for ClickHouse Decimal columns."""
    return Decimal(str(round(float(value or 0), 2)))


# --------------------------------------------------------------------------- rules
def validate_rule(rule: dict[str, Any]) -> None:
    missing = [k for k in REQUIRED if k not in rule]
    if missing:
        raise ValueError(f"rule {rule.get('id', '?')}: missing {missing}")
    if not re.fullmatch(r"(DQ-\d{3}|E\d)", rule["id"]):
        raise ValueError(f"rule id {rule['id']!r} must look like DQ-001")
    if rule["severity"] not in SEVERITIES:
        raise ValueError(f"rule {rule['id']}: severity must be one of {SEVERITIES}")
    if rule["layer"] not in LAYERS:
        raise ValueError(f"rule {rule['id']}: layer must be one of {LAYERS}")
    if rule["layer"] == "warehouse" and not rule.get("sql"):
        raise ValueError(f"rule {rule['id']}: warehouse rules need sql")
    if rule["layer"] != "warehouse" and not rule.get("implemented_by"):
        raise ValueError(f"rule {rule['id']}: non-warehouse rules name the DAG or app in implemented_by")
    windowed = "{since:DateTime}" in rule.get("sql", "")
    if windowed != ("lookback_days" in rule):
        raise ValueError(f"rule {rule['id']}: lookback_days and a {{since:DateTime}} filter go together")
    if windowed and not (isinstance(rule["lookback_days"], int) and rule["lookback_days"] > 0):
        raise ValueError(f"rule {rule['id']}: lookback_days must be a positive whole number")


def load_rules(layer: str | None = None, rules_dir: Path | str = RULES_DIR) -> list[dict[str, Any]]:
    import yaml

    rules: list[dict[str, Any]] = []
    for path in sorted(Path(rules_dir).glob("*.yml")):
        for rule in yaml.safe_load(path.read_text(encoding="utf-8")) or []:
            validate_rule(rule)
            rules.append(rule)
    ids = [r["id"] for r in rules]
    duplicates = {i for i in ids if ids.count(i) > 1}
    if duplicates:
        raise ValueError(f"duplicate rule ids: {sorted(duplicates)}")
    return [r for r in rules if layer is None or r["layer"] == layer]


def rule_by_id(rule_id: str) -> dict[str, Any]:
    return next(r for r in load_rules() if r["id"] == rule_id)


# --------------------------------------------------------------------------- execution
def _client():
    from ecom.hooks.clickhouse import ClickHouseHook

    return ClickHouseHook().get_client()


EPOCH = datetime(1970, 1, 1)


def since(rule: dict[str, Any], full_history: bool = False, now: datetime | None = None) -> datetime:
    """Start of a windowed rule's lookback: `lookback_days` back, or everything for a full sweep."""
    if full_history or "lookback_days" not in rule:
        return EPOCH
    return (now or utcnow()) - timedelta(days=rule["lookback_days"])


def execute_rule(rule: dict[str, Any], run_id: str | None = None, client=None,
                 full_history: bool = False) -> dict[str, Any]:
    """Run one warehouse rule; record the result and sync its exceptions.

    A windowed rule (`lookback_days`) only sees recent rows, so a finding that leaves the window
    has aged out, not been fixed: such runs never auto-resolve. `full_history=True` checks every
    row, and resolves what has really cleared (run it once after a seed, or to re-check old findings).
    """
    client = client or _client()
    windowed = "lookback_days" in rule
    result = client.query(f"SELECT * FROM ({rule['sql'].strip().rstrip(';')}) LIMIT {MAX_ROWS}",
                          parameters={"since": since(rule, full_history)} if windowed else None)
    rows = [dict(zip(result.column_names, row, strict=True)) for row in result.result_rows]
    return record(rule, rows, run_id=run_id, client=client, resolve_missing=full_history or not windowed)


def record(rule: dict[str, Any], rows: list[dict[str, Any]], run_id: str | None = None, client=None,
           resolve_missing: bool = True) -> dict[str, Any]:
    """Write a rule outcome (from SQL, a reconciliation or a stream app) and sync exceptions.

    resolve_missing: auto-resolve open exceptions this run did not see (only when the run saw
    everything the rule covers)."""
    client = client or _client()
    now = utcnow()
    money = round(sum(float(r.get("amount") or 0) for r in rows), 2)
    sample = json.dumps([{k: str(v) for k, v in r.items()} for r in rows[:5]], ensure_ascii=False)
    client.insert(
        "rule_results",
        [[run_id or uuid.uuid4().hex, rule["id"], rule["name"], rule["severity"], rule["layer"], now,
          len(rows), bdt(money), not rows, sample]],
        column_names=["run_id", "rule_id", "rule_name", "severity", "layer", "checked_at", "violations",
                      "money_at_risk", "passed", "sample"],
        database="dq",
    )
    new = sync_exceptions(client, rule, rows, now, resolve_missing=resolve_missing)
    summary = {"rule_id": rule["id"], "severity": rule["severity"], "violations": len(rows),
               "money_at_risk": money, "new_exceptions": new}
    log.info("%s %s: %d violations, %d new, BDT %.2f at risk", rule["id"], rule["name"], len(rows), new, money)
    return summary


def sync_exceptions(client, rule: dict[str, Any], rows: list[dict[str, Any]], now: datetime,
                    resolve_missing: bool = True) -> int:
    existing = {
        row[0]: row[1:]
        for row in client.query(
            "SELECT exception_id, status, first_seen, resolution, order_id, money_at_risk, detail "
            "FROM dq.exceptions FINAL WHERE rule_id = {rule:String}",
            parameters={"rule": rule["id"]},
        ).result_rows
    }
    out: list[list[Any]] = []
    seen: set[str] = set()
    new = 0
    for row in rows:
        exception_id = f"{rule['id']}:{row['ref']}"
        seen.add(exception_id)
        status, first_seen, note, *_ = existing.get(exception_id, (None, now, None))
        if status == "false_positive":
            continue  # a person already decided this is fine
        if status is None or status not in OPEN_STATES:
            new += status is None
            status, note = "open", None  # new, or back after it was resolved
        order_id = row.get("order_id")
        # `note` keeps a person's decision on a still-open finding ("escalated to the finance lead")
        out.append([exception_id, rule["id"], rule["severity"], str(row["ref"]),
                    int(order_id) if order_id is not None else None, bdt(row.get("amount")),
                    str(row.get("detail", ""))[:1000], status, first_seen, now, None, note, now])
    for exception_id, (status, first_seen, _note, order_id, money, detail) in existing.items():
        if resolve_missing and status in OPEN_STATES and exception_id not in seen:
            out.append([exception_id, rule["id"], rule["severity"], exception_id.split(":", 1)[1], order_id, money,
                        detail, "auto_resolved", first_seen, now, now, "condition cleared", now])
    if out:
        client.insert("exceptions", out, column_names=EXCEPTION_COLUMNS, database="dq")
    return new


def set_exception_status(exception_id: str, status: str, resolution: str, client=None) -> None:
    """Record a person's decision (Airflow HITL) on an exception."""
    client = client or _client()
    rows = client.query(
        "SELECT rule_id, severity, ref, order_id, money_at_risk, detail, first_seen, last_seen "
        "FROM dq.exceptions FINAL WHERE exception_id = {id:String}", parameters={"id": exception_id},
    ).result_rows
    if not rows:
        raise KeyError(exception_id)
    rule_id, severity, ref, order_id, money, detail, first_seen, last_seen = rows[0]
    now = utcnow()
    closed = status in ("resolved", "false_positive")
    client.insert("exceptions", [[exception_id, rule_id, severity, ref, order_id, money, detail, status,
                                  first_seen, last_seen, now if closed else None, resolution, now]],
                  column_names=EXCEPTION_COLUMNS, database="dq")


def scorecard(results: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarise a run; raise when a P1 rule produced new exceptions (fires the failure notifier)."""
    results = [r for r in results if r]
    summary = {
        "rules": len(results),
        "failing": sorted(r["rule_id"] for r in results if r["violations"]),
        "new_exceptions": sum(r["new_exceptions"] for r in results),
        "money_at_risk": round(sum(r["money_at_risk"] for r in results), 2),
    }
    new_p1 = [r for r in results if r["severity"] == "P1" and r["new_exceptions"]]
    if new_p1:
        detail = ", ".join(f"{r['rule_id']} (+{r['new_exceptions']})" for r in new_p1)
        raise RuntimeError(f"new P1 data-quality exceptions: {detail}; summary {summary}")
    return summary


# --------------------------------------------------------------------------- stream events
def p1_violation(*args: Any, **_ignored: Any) -> dict[str, Any] | None:
    """apply_function for the Kafka event trigger: fire only for P1 violations.

    The Kafka message is the last positional argument. Airflow 3.2 + Kafka provider 3.0 hand an
    AssetWatcher's trigger its (empty) apply_function_kwargs still serialized, as
    {'Encoding.VAR': ..., 'Encoding.TYPE': ...}; a strict signature crashed the trigger on every
    message, and the consumer had already committed it, so every P1 was lost. Ignore extras.
    """
    message = args[-1]
    try:
        value = json.loads(message.value())
    except (TypeError, ValueError):
        return None
    return value if value.get("severity") == "P1" else None
