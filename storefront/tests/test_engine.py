"""Business invariants of the simulated store, checked on 10 days of in-memory history.

Faults are injected at 20× the background rate; every invariant must hold except where the
ground truth says a fault was injected on purpose.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal

import pytest

from storefront import domain as d
from storefront.seed import SeedPlan, simulate_history
from storefront.sinks import MemorySink

NOW = datetime(2026, 11, 9, 12, 0)


@pytest.fixture(scope="module")
def history():
    sink = MemorySink()
    plan = SeedPlan(days=10, orders_per_day=150, customers=400, sellers=10, products=40,
                    random_seed=11, chaos_multiplier=20.0)
    world, placed, still_open = simulate_history(sink, plan, NOW)
    rows = {table: list(by_key.values()) for table, by_key in sink.rows.items()}
    truth: dict[str, set[str]] = defaultdict(set)
    truth_orders: dict[str, set[int]] = defaultdict(set)
    for gt in rows["ground_truth"]:
        truth[gt["rule_id"]].add(gt["ref"])
        if gt["order_id"] is not None:
            truth_orders[gt["rule_id"]].add(gt["order_id"])
    return {"rows": rows, "world": world, "placed": placed, "open": still_open,
            "truth": truth, "truth_orders": truth_orders}


def test_volume_is_realistic(history):
    assert 900 < history["placed"] < 4000
    assert len(history["rows"]["orders"]) == history["placed"]


def test_order_totals_follow_the_formula(history):
    for o in history["rows"]["orders"]:
        assert o["total_amount"] == o["subtotal"] - o["discount_total"] + o["shipping_fee"]


def test_line_totals_and_header_subtotals(history):
    lines = defaultdict(Decimal)
    for item in history["rows"]["order_items"]:
        assert item["line_total"] == item["quantity"] * item["unit_price"] - item["discount"]
        lines[item["order_id"]] += item["line_total"]
    mismatched = {o["order_id"] for o in history["rows"]["orders"] if o["subtotal"] != lines[o["order_id"]]}
    assert mismatched == history["truth_orders"]["DQ-008"]


def test_status_changes_follow_the_state_machine(history):
    by_order = defaultdict(list)
    for h in sorted(history["rows"]["order_status_history"], key=lambda r: r["history_id"]):
        by_order[h["order_id"]].append((h["from_status"], h["to_status"]))
    illegal = {oid for oid, steps in by_order.items()
               for frm, to in steps if to not in d.ALLOWED_TRANSITIONS[frm]}
    assert illegal == history["truth_orders"]["DQ-004"]
    final = {o["order_id"]: o["status"] for o in history["rows"]["orders"]}
    assert all(steps[-1][1] == final[oid] for oid, steps in by_order.items())


def test_inventory_never_goes_negative_and_matches_movements(history):
    moved = defaultdict(int)
    for m in history["rows"]["inventory_movements"]:
        moved[(m["sku_id"], m["warehouse_id"])] += m["qty_delta"]
    for inv in history["rows"]["inventory"]:
        assert inv["on_hand"] >= 0
        assert 0 <= inv["reserved"] <= inv["on_hand"]
        assert moved[(inv["sku_id"], inv["warehouse_id"])] == inv["on_hand"]


def test_one_capture_per_order_unless_double_charged(history):
    captures = Counter(p["order_id"] for p in history["rows"]["payments"] if p["status"] != "pending"
                       and p["captured_at"] is not None)
    doubled = {oid for oid, n in captures.items() if n > 1}
    assert doubled == history["truth_orders"]["DQ-002"]


def test_refunds_never_exceed_the_payment_unless_injected(history):
    """A return refunds what the customer paid for the line: its price minus its coupon share."""
    refunded = defaultdict(Decimal)
    for r in history["rows"]["refunds"]:
        if r["status"] == "completed":
            refunded[r["payment_id"]] += r["amount"]
    payments = {p["payment_id"]: p for p in history["rows"]["payments"]}
    over = {payments[pid]["order_id"] for pid, amount in refunded.items() if amount > payments[pid]["amount"]}
    assert over == history["truth_orders"]["DQ-010"]


def test_delivered_prepaid_orders_were_paid_unless_injected(history):
    paid = {p["order_id"] for p in history["rows"]["payments"] if p["captured_at"] is not None}
    delivered_unpaid = {o["order_id"] for o in history["rows"]["orders"]
                        if o["status"] == "delivered" and o["payment_method"] != "cod" and o["order_id"] not in paid}
    assert delivered_unpaid <= history["truth_orders"]["DQ-004"]


def test_missing_transactions_exist_only_at_the_gateway(history):
    store_txns = {p["gateway_txn_id"] for p in history["rows"]["payments"] if p["gateway_txn_id"]}
    lost = {row["gateway_txn_id"] for row in history["rows"]["gateway_ledger"] if not row["recorded_in_store"]}
    assert lost == history["truth"]["DQ-003"]
    assert not lost & store_txns


def test_timestamps_are_possible(history):
    signups = {c["customer_id"]: c["signup_at"] for c in history["rows"]["customers"]}
    for o in history["rows"]["orders"]:
        assert o["placed_at"] >= signups[o["customer_id"]]
        assert o["placed_at"] <= NOW
    bad = {s["order_id"] for s in history["rows"]["shipments"]
           if s["delivered_at"] and s["shipped_at"] and s["delivered_at"] < s["shipped_at"]}
    assert bad == history["truth_orders"]["DQ-011"]


def test_unique_business_keys(history):
    rows = history["rows"]
    for table, column in (("orders", "idempotency_key"), ("orders", "order_number"),
                          ("shipments", "tracking_no"), ("reviews", "order_item_id"),
                          ("gateway_ledger", "gateway_txn_id")):
        values = [r[column] for r in rows.get(table, [])]
        assert len(values) == len(set(values)), f"{table}.{column} not unique"


def test_injected_faults_are_recorded(history):
    for rule in ("DQ-001", "DQ-002", "DQ-003", "DQ-004", "DQ-008", "DQ-011"):
        assert history["truth"][rule], f"no {rule} injected"


def test_statuses_and_enums_are_valid(history):
    rows = history["rows"]
    assert {o["status"] for o in rows["orders"]} <= set(d.ORDER_STATUSES)
    assert {p["status"] for p in rows["payments"]} <= set(d.PAYMENT_STATUSES)
    assert {s["status"] for s in rows["shipments"]} <= set(d.SHIPMENT_STATUSES)
    assert {r["rating"] for r in rows.get("reviews", [])} <= {1, 2, 3, 4, 5}


def test_history_is_reproducible():
    def run():
        sink = MemorySink()
        plan = SeedPlan(days=3, orders_per_day=100, customers=150, sellers=5, products=15, random_seed=3)
        simulate_history(sink, plan, NOW)
        return {t: len(v) for t, v in sink.rows.items()}

    assert run() == run()


def test_serial_refusers_are_a_fixed_small_share():
    from storefront.engine import SERIAL_REFUSER_SHARE, serial_refuser

    share = sum(serial_refuser(i) for i in range(1, 50_001)) / 50_000
    assert abs(share - SERIAL_REFUSER_SHARE) < 0.005
    assert [serial_refuser(i) for i in range(1, 200)] == [serial_refuser(i) for i in range(1, 200)]


def test_serial_refusers_refuse_cod_far_more_often(history):
    from storefront.engine import serial_refuser

    cod = [o for o in history["rows"]["orders"] if o["payment_method"] == "cod" and o["status"] in ("rto", "delivered")]
    rate = {flag: [o["status"] == "rto" for o in cod if serial_refuser(o["customer_id"]) == flag]
            for flag in (True, False)}
    assert sum(rate[True]) / len(rate[True]) > 3 * sum(rate[False]) / len(rate[False])
