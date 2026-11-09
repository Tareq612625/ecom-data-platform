from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from storefront.ddl import generate, render_bronze, render_clickhouse_sink, render_debezium, render_silver
from storefront.reports import next_banking_day
from storefront.scenarios import PRESETS, ScenarioManager
from storefront.schema import CAPTURED_TABLES, pk_columns

REPO = Path(__file__).resolve().parents[2]


def test_twenty_seven_captured_tables():
    assert len(CAPTURED_TABLES) == 27


def test_every_captured_table_has_key_and_audit_columns():
    for table in CAPTURED_TABLES:
        assert pk_columns(table), table.name
        assert {"created_at", "updated_at"} <= set(table.c.keys()), table.name


def test_clickhouse_ddl_covers_every_table():
    bronze, silver = render_bronze(), render_silver()
    for table in CAPTURED_TABLES:
        assert f"bronze.`{table.name}_cdc`" in bronze
        assert f"silver.`{table.name}`" in silver
        assert f"silver.`{table.name}_mv`" in silver


def test_connectors_cover_every_table():
    debezium = render_debezium()
    sink = render_clickhouse_sink()
    included = debezium["table.include.list"].split(",")
    assert len(included) == 28 and "dbo.debezium_signal" in included
    assert len(sink["topics"].split(",")) == 27
    assert "debezium_signal" not in sink["topics"]


def test_generated_files_are_up_to_date():
    assert generate(REPO, check=True) == [], "run `python -m storefront generate` from the repo root"


def test_generated_json_is_valid():
    for rel in ("kafka/connectors/sources/debezium-sqlserver-ecom.json",
                "kafka/connectors/sinks/clickhouse-sink-cdc.json",
                "kafka/connectors/sinks/clickhouse-sink-web-events.json"):
        json.loads((REPO / rel).read_text(encoding="utf-8"))


def test_banking_days_skip_friday_and_saturday():
    assert next_banking_day(date(2026, 11, 12)) == date(2026, 11, 15)  # Thursday -> Sunday
    assert next_banking_day(date(2026, 11, 15)) == date(2026, 11, 16)


def test_scenario_switching():
    manager = ScenarioManager()
    manager.apply({"command": "scenario", "scenario": "bkash_outage", "duration_minutes": 5})
    assert manager.current().payment_success("bkash") < 0.5
    manager.apply({"command": "pause"})
    assert manager.paused
    manager.apply({"command": "resume"})
    assert not manager.paused
    assert set(PRESETS) >= {"normal", "campaign_11_11", "bkash_outage", "courier_delay", "dq_chaos"}
