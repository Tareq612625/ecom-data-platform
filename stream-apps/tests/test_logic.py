from __future__ import annotations

from stream_apps import logic


def test_allowed_transition_passes_and_illegal_is_flagged():
    ok = {"history_id": 1, "order_id": 9, "from_status": "packed", "to_status": "shipped"}
    assert logic.check_transition(ok) is None
    found = logic.check_transition({"history_id": 2, "order_id": 9, "from_status": "delivered", "to_status": "placed"})
    assert found["rule_id"] == "DQ-007" and found["violation_id"] == "DQ-007:2"
    assert logic.check_transition({"history_id": 3, "order_id": 9, "from_status": None, "to_status": "placed"}) is None


def test_second_capture_on_one_order_raises_p1_once():
    state: list[int] = []
    state, first = logic.track_capture(state, {"payment_id": 1, "order_id": 7, "amount": 500.0})
    assert first is None
    state, second = logic.track_capture(state, {"payment_id": 2, "order_id": 7, "amount": 500.0})
    assert second["rule_id"] == "DQ-002" and second["severity"] == "P1" and second["ref"] == "7"
    state, replay = logic.track_capture(state, {"payment_id": 2, "order_id": 7, "amount": 500.0})
    assert replay is None  # a re-delivered record never alerts twice


def test_gateway_outage_needs_volume_and_a_jump_over_baseline():
    baseline = logic.Baseline()
    normal = {"value": {"gateway": "bkash", "attempts": 20, "failures": 1}}
    for _ in range(5):
        assert logic.evaluate_gateway_window(normal, baseline) is None
    outage = logic.evaluate_gateway_window({"value": {"gateway": "bkash", "attempts": 20, "failures": 12}}, baseline)
    assert outage["alert_type"] == "payment_gateway" and outage["severity"] == "P1"
    quiet = logic.evaluate_gateway_window({"value": {"gateway": "bkash", "attempts": 3, "failures": 3}}, baseline)
    assert quiet is None  # too few attempts to judge


def test_trending_requires_volume_and_ratio():
    baseline = logic.Baseline()
    for _ in range(4):
        logic.evaluate_trend({"start": 0, "end": 1, "value": {"sku_id": 1, "score": 10, "views": 10, "carts": 0,
                                                              "orders": 0}}, baseline)
    hot = logic.evaluate_trend({"start": 2, "end": 3, "value": {"sku_id": 1, "score": 60, "views": 30, "carts": 10,
                                                                "orders": 0}}, baseline)
    assert hot is not None and hot["ratio"] >= 3
    assert logic.trend_points({"event_type": "search", "sku_id": None}) is None
    assert logic.trend_points({"event_type": "add_to_cart", "sku_id": 5})["score"] == 3.0


def test_low_stock_alerts_once_per_dip():
    alerted, found = logic.check_stock({"sku_id": 1, "warehouse_id": 2, "on_hand": 12, "reserved": 5}, False)
    assert alerted and found["alert_type"] == "low_stock"
    alerted, again = logic.check_stock({"sku_id": 1, "warehouse_id": 2, "on_hand": 11, "reserved": 5}, alerted)
    assert again is None
    alerted, _ = logic.check_stock({"sku_id": 1, "warehouse_id": 2, "on_hand": 200, "reserved": 5}, alerted)
    assert alerted is False  # re-armed after restock


def test_alert_throttling():
    assert logic.should_send(None, 1_000)
    assert not logic.should_send(1_000, 1_000 + 60_000)
    assert logic.should_send(1_000, 1_000 + 16 * 60_000)


def test_review_language_sentiment_and_aspects():
    bn = logic.enrich_review({"review_id": 1, "product_id": 2, "rating": 1, "body": "ডেলিভারি অনেক দেরিতে হয়েছে।"})
    assert bn["language"] == "bn" and bn["sentiment"] == "negative" and "delivery" in bn["aspects"]
    banglish = logic.enrich_review({"review_id": 2, "product_id": 2, "rating": 5,
                                    "body": "Product ta khub valo, delivery onek fast chilo."})
    assert banglish["language"] == "banglish" and banglish["sentiment"] == "positive"
    en = logic.enrich_review({"review_id": 3, "product_id": 2, "rating": 2, "body": "Looks fake, not original."})
    assert en["language"] == "en" and "authenticity" in en["aspects"]


def test_review_spike_alerts_once_per_window():
    window = {"start": 0, "value": {"product_id": 4, "total": 8, "negative": 6}}
    alerted, found = logic.evaluate_review_window(window, False)
    assert alerted and found["alert_type"] == "review_spike"
    _, again = logic.evaluate_review_window(window, alerted)
    assert again is None
