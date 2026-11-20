"""DQ engine and partner-file loading, against a fake ClickHouse client (no Airflow, no server)."""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "airflow" / "plugins"))

from ecom import dq, recon  # noqa: E402


class FakeClient:
    """Records inserts; answers queries from a queue of (column_names, rows)."""

    def __init__(self, answers=()):
        self.answers = list(answers)
        self.queries: list[tuple[str, dict | None]] = []
        self.inserts: list[tuple[str, list, list]] = []

    def query(self, sql, parameters=None):
        self.queries.append((sql, parameters))
        columns, rows = self.answers.pop(0) if self.answers else ([], [])
        return SimpleNamespace(column_names=columns, result_rows=rows)

    def insert(self, table, rows, column_names=None, database=None):
        self.inserts.append((table, rows, column_names))


WINDOWED = {"id": "DQ-001", "name": "dup", "severity": "P2", "owner": "ops", "layer": "warehouse",
            "description": "d", "lookback_days": 7, "sql": "SELECT 1 WHERE placed_at >= {since:DateTime}"}
FINDING = (["ref", "order_id", "amount", "detail"], [("2", 2, 10.0, "dup of 1")])
EXISTING = ["exception_id", "status", "first_seen", "resolution", "order_id", "money_at_risk", "detail"]
OPEN_OLD = (EXISTING, [("DQ-001:1", "open", datetime(2026, 1, 1), None, 1, 99.0, "dup of 0")])


def statuses(client):
    return {row[0]: row[7] for table, rows, _ in client.inserts if table == "exceptions" for row in rows}


def test_since_uses_the_lookback_unless_full_history():
    now = datetime(2026, 11, 20, 12, 0)
    assert dq.since(WINDOWED, now=now) == datetime(2026, 11, 13, 12, 0)
    assert dq.since(WINDOWED, full_history=True, now=now) == dq.EPOCH
    assert dq.since({"id": "DQ-004"}, now=now) == dq.EPOCH


def test_lookback_days_and_since_filter_must_come_together():
    dq.validate_rule(WINDOWED)
    with pytest.raises(ValueError, match="go together"):
        dq.validate_rule({**WINDOWED, "sql": "SELECT 1"})
    with pytest.raises(ValueError, match="go together"):
        dq.validate_rule({k: v for k, v in WINDOWED.items() if k != "lookback_days"})
    with pytest.raises(ValueError, match="positive"):
        dq.validate_rule({**WINDOWED, "lookback_days": 0})


def test_windowed_run_passes_since_and_keeps_aged_out_findings_open():
    client = FakeClient([FINDING, OPEN_OLD])
    dq.execute_rule(WINDOWED, run_id="r", client=client)
    assert client.queries[0][1]["since"] > dq.EPOCH
    assert statuses(client) == {"DQ-001:2": "open"}  # DQ-001:1 aged out of the window: untouched


def test_full_history_run_resolves_what_really_cleared():
    client = FakeClient([FINDING, OPEN_OLD])
    dq.execute_rule(WINDOWED, run_id="r", client=client, full_history=True)
    assert client.queries[0][1]["since"] == dq.EPOCH
    assert statuses(client) == {"DQ-001:2": "open", "DQ-001:1": "auto_resolved"}


def test_auto_resolve_keeps_order_amount_and_detail():
    client = FakeClient([FINDING, OPEN_OLD])
    dq.execute_rule(WINDOWED, run_id="r", client=client, full_history=True)
    resolved = next(r for _, rows, _ in client.inserts for r in rows if r[0] == "DQ-001:1")
    assert (resolved[4], resolved[5], resolved[6]) == (1, 99.0, "dup of 0")


def test_a_persons_note_survives_the_next_run():
    escalated = (EXISTING, [("DQ-001:2", "investigating", datetime(2026, 1, 1), "escalated to the finance lead",
                             2, 10.0, "dup of 1")])
    client = FakeClient([FINDING, escalated])
    dq.execute_rule(WINDOWED, run_id="r", client=client)
    row = next(r for _, rows, _ in client.inserts for r in rows if r[0] == "DQ-001:2")
    assert (row[7], row[11]) == ("investigating", "escalated to the finance lead")


def test_unwindowed_rule_still_auto_resolves():
    rule = {k: v for k, v in WINDOWED.items() if k != "lookback_days"} | {"sql": "SELECT 1"}
    client = FakeClient([FINDING, OPEN_OLD])
    dq.execute_rule(rule, run_id="r", client=client)
    assert client.queries[0][1] is None
    assert statuses(client)["DQ-001:1"] == "auto_resolved"


def test_every_windowed_yaml_rule_is_consistent():
    windowed = [r for r in dq.load_rules(rules_dir=ROOT / "airflow" / "include" / "dq_rules") if "lookback_days" in r]
    assert {r["id"] for r in windowed} == {"DQ-001", "DQ-007", "DQ-017"}


# --------------------------------------------------------------------------- partner files
def _write(tmp_path, kind, partner, name, header, rows):
    path = tmp_path / kind / partner / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")
    return {"path": str(path), "kind": kind}


def test_batches_split_files_evenly():
    files = [{"path": str(i), "kind": "settlements"} for i in range(120)]
    assert [len(b) for b in recon.batches(files)] == [50, 50, 20]
    assert recon.batches([]) == []


def test_load_files_inserts_once_per_table_and_marks_every_file(tmp_path):
    s_header = "settlement_date,gateway_txn_id,order_ref,type,amount,fee,net_amount,occurred_at"
    r_header = "remittance_date,tracking_no,cod_amount,remitted_amount,delivered_at"
    files = [
        _write(tmp_path, "settlements", "bkash", "a.csv", s_header,
               ["2026-11-01,T1,O1,capture,100,1.5,98.5,2026-11-01T10:00:00"]),
        _write(tmp_path, "settlements", "nagad", "b.csv", s_header,
               ["2026-11-01,T2,O2,capture,50,1,49,2026-11-01T11:00:00",
                "2026-11-01,T3,O3,refund,-50,0,-50,2026-11-01T12:00:00"]),
        _write(tmp_path, "remittances", "pathao", "c.csv", r_header,
               ["2026-11-02,P1,300,297,2026-11-01T15:00:00"]),
        _write(tmp_path, "remittances", "redx", "empty.csv", r_header, []),
    ]
    client = FakeClient()
    assert recon.load_files(client, files) == 4
    tables = [t for t, _, _ in client.inserts]
    assert tables == ["gateway_settlements", "courier_remittances", "loaded_files"]
    settlements = client.inserts[0][1]
    assert [r[0] for r in settlements] == ["bkash", "nagad", "nagad"]  # partner from the folder name
    assert [r[2] for r in client.inserts[2][1]] == [1, 2, 1, 0]  # the empty file is marked loaded too
