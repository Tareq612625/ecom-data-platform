"""Cross-component checks: rules that live in more than one place must agree.

Run from the repo root with the storefront, stream-apps and ml packages installed:
    pytest tests
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "airflow" / "plugins"))  # ecom.dq without installing Airflow


def _yaml_rules() -> list[dict]:
    rules = []
    for path in sorted((ROOT / "airflow" / "include" / "dq_rules").glob("*.yml")):
        rules += yaml.safe_load(path.read_text(encoding="utf-8"))
    return rules


def test_state_machine_is_the_same_in_store_stream_and_warehouse():
    from storefront.domain import ALLOWED_TRANSITIONS
    from stream_apps.logic import ALLOWED_TRANSITIONS as STREAM

    store = {(frm or "", to) for frm, targets in ALLOWED_TRANSITIONS.items() for to in targets}
    sql = next(r["sql"] for r in _yaml_rules() if r["id"] == "DQ-007")
    warehouse = set(re.findall(r"\('(\w*)', '(\w+)'\)", sql))
    assert store == set(STREAM) == warehouse


def test_all_seventeen_rules_are_defined_once():
    ids = [r["id"] for r in _yaml_rules()]
    assert len(ids) == len(set(ids))
    assert {f"DQ-{n:03d}" for n in range(1, 18)} <= set(ids)


def test_every_rule_is_valid():
    from ecom.dq import validate_rule

    for rule in _yaml_rules():
        validate_rule(rule)


def test_injected_faults_have_a_detecting_rule():
    from storefront.domain import CHAOS_RULES

    assert set(CHAOS_RULES) <= {r["id"] for r in _yaml_rules()}


def test_rule_sql_returns_the_contract_columns():
    for rule in _yaml_rules():
        if rule["layer"] != "warehouse":
            continue
        first_select = rule["sql"].split("FROM", 1)[0]
        for column in ("ref", "order_id", "amount", "detail"):
            assert re.search(rf"\b{column}\b", first_select), f"{rule['id']} must return {column}"
