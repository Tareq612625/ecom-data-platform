"""The stream apps (docs/03-streaming.md §3). Each `run_*` builds a Quix topology and runs forever."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from stream_apps import logic
from stream_apps.common import avro_topic, cdc_topic, counted, json_topic, log, make_app, op_in, plain

VIOLATIONS = "dq.violations.v1"
ALERTS = "alerts.v1"


def run_integrity_monitor() -> None:
    """DQ-007 illegal status changes (stateless) and DQ-002 double captures (state per order)."""
    app = make_app("integrity-monitor")
    out = json_topic(app, VIOLATIONS)

    history = app.dataframe(cdc_topic(app, "order_status_history"))
    history = history.filter(op_in("c", "r")).apply(plain).apply(logic.check_transition)
    history = history.filter(lambda v: v is not None).apply(counted("integrity-monitor", VIOLATIONS))
    history.to_topic(out, key=lambda v: v["violation_id"])

    payments = app.dataframe(cdc_topic(app, "payments"))
    payments = payments.filter(op_in("c", "u", "r"))
    payments = payments.filter(lambda r: r.get("captured_at") is not None and r.get("method") != "cod")
    payments = payments.apply(plain).group_by("order_id", name="captures-by-order")

    def capture(row: dict[str, Any], state) -> dict[str, Any] | None:
        captured, found = logic.track_capture(state.get("captured", []), row)
        state.set("captured", captured)
        return found

    payments = payments.apply(capture, stateful=True).filter(lambda v: v is not None)
    payments = payments.apply(counted("integrity-monitor", VIOLATIONS))
    payments.to_topic(out, key=lambda v: v["violation_id"])
    app.run()


def run_gateway_health(min_attempts: int = 6) -> None:
    """Payment-gateway outage: 5-minute failure rate per gateway vs its usual rate."""
    app = make_app("gateway-health")
    out = json_topic(app, ALERTS)
    attempts = app.dataframe(cdc_topic(app, "payment_attempts")).filter(op_in("c"))
    attempts = attempts.apply(lambda r: {"gateway": r["gateway"], "ok": r["result"] == "success"})
    attempts = attempts.group_by("gateway", name="attempts-by-gateway")
    windows = attempts.tumbling_window(timedelta(minutes=5)).reduce(
        reducer=lambda agg, v: {**agg, "attempts": agg["attempts"] + 1, "failures": agg["failures"] + (not v["ok"])},
        initializer=lambda v: {"gateway": v["gateway"], "attempts": 1, "failures": int(not v["ok"])},
    ).final()

    def evaluate(window: dict[str, Any], state) -> dict[str, Any] | None:
        baseline = logic.Baseline.from_dict(state.get("baseline"))
        found = logic.evaluate_gateway_window(window, baseline, min_attempts=min_attempts)
        state.set("baseline", baseline.to_dict())
        return found

    alerts = windows.apply(evaluate, stateful=True).filter(lambda v: v is not None)
    alerts.apply(counted("gateway-health", ALERTS)).to_topic(out, key=lambda v: v["alert_key"])
    app.run()


def run_trending_detector() -> None:
    """Demand jump per SKU: 15-minute hopping windows (5-minute step) vs the SKU's usual score."""
    app = make_app("trending-detector", offset_reset="latest")
    trending_topic = json_topic(app, "enriched.trending_products.v1")
    alerts_topic = json_topic(app, ALERTS)
    events = app.dataframe(avro_topic(app, "events.web.v1"))
    events = events.apply(plain).apply(logic.trend_points).filter(lambda v: v is not None)
    events = events.group_by("sku_id", name="events-by-sku")
    windows = events.hopping_window(timedelta(minutes=15), timedelta(minutes=5)).reduce(
        reducer=lambda agg, v: {"sku_id": agg["sku_id"], "score": agg["score"] + v["score"],
                                "views": agg["views"] + v["views"], "carts": agg["carts"] + v["carts"],
                                "orders": agg["orders"] + v["orders"]},
        initializer=lambda v: dict(v),
    ).final()

    def evaluate(window: dict[str, Any], state) -> dict[str, Any] | None:
        baseline = logic.Baseline.from_dict(state.get("baseline"))
        found = logic.evaluate_trend(window, baseline)
        state.set("baseline", baseline.to_dict())
        return found

    trending = windows.apply(evaluate, stateful=True).filter(lambda v: v is not None)
    trending.apply(counted("trending-detector", "enriched.trending_products.v1")).to_topic(
        trending_topic, key=lambda v: str(v["sku_id"]))
    hot = trending.filter(lambda v: v["ratio"] >= 5).apply(
        lambda v: logic.alert("trending", "P3", str(v["sku_id"]), f"SKU {v['sku_id']} is trending",
                              f"demand {v['ratio']}x its usual level ({v['views']} views, {v['carts']} carts)",
                              v["ratio"], 5.0))
    hot.to_topic(alerts_topic, key=lambda v: v["alert_key"])
    app.run()


def run_stock_guard() -> None:
    """Low-stock alert per SKU and warehouse, once per dip."""
    app = make_app("stock-guard")
    out = json_topic(app, ALERTS)
    inventory = app.dataframe(cdc_topic(app, "inventory")).filter(op_in("c", "u")).apply(plain)

    def guard(row: dict[str, Any], state) -> dict[str, Any] | None:
        alerted, found = logic.check_stock(row, state.get("alerted", False))
        state.set("alerted", alerted)
        return found

    alerts = inventory.apply(guard, stateful=True).filter(lambda v: v is not None)
    alerts.apply(counted("stock-guard", ALERTS)).to_topic(out, key=lambda v: v["alert_key"])
    app.run()


def run_review_enricher() -> None:
    """Language, sentiment and aspects for every review; alert on a day's negative spike per product."""
    app = make_app("review-enricher")
    sentiment_topic = json_topic(app, "enriched.review_sentiment.v1")
    alerts_topic = json_topic(app, ALERTS)
    reviews = app.dataframe(cdc_topic(app, "reviews")).filter(op_in("c", "r")).apply(plain)

    enriched = reviews.apply(logic.enrich_review)
    enriched.apply(counted("review-enricher", "enriched.review_sentiment.v1")).to_topic(
        sentiment_topic, key=lambda v: str(v["review_id"]))

    live = reviews.filter(op_in("c")).apply(
        lambda r: {"product_id": r["product_id"], "negative": int(logic.enrich_review(r)["sentiment"] == "negative")})
    live = live.group_by("product_id", name="reviews-by-product")
    windows = live.tumbling_window(timedelta(days=1)).reduce(
        reducer=lambda agg, v: {"product_id": agg["product_id"], "total": agg["total"] + 1,
                                "negative": agg["negative"] + v["negative"]},
        initializer=lambda v: {"product_id": v["product_id"], "total": 1, "negative": v["negative"]},
    ).current()

    def evaluate(window: dict[str, Any], state) -> dict[str, Any] | None:
        key = f"alerted:{window['start']}"
        alerted, found = logic.evaluate_review_window(window, state.get(key, False))
        state.set(key, alerted)
        return found

    windows.apply(evaluate, stateful=True).filter(lambda v: v is not None).to_topic(
        alerts_topic, key=lambda v: v["alert_key"])
    app.run()


def run_rto_scorer() -> None:
    """Score every new COD order for refusal risk; reload the model when Airflow promotes one."""
    from stream_apps.scoring import RiskScorer

    app = make_app("rto-scorer", offset_reset="latest")
    out = json_topic(app, "enriched.order_risk.v1")
    scorer = RiskScorer()

    updates = app.dataframe(json_topic(app, "ml.model_updates.v1"))
    updates.update(lambda msg: scorer.request_reload(msg))

    orders = app.dataframe(cdc_topic(app, "orders")).filter(op_in("c")).apply(plain)
    orders = orders.filter(lambda r: r.get("payment_method") == "cod").apply(scorer.score)
    orders.apply(counted("rto-scorer", "enriched.order_risk.v1")).to_topic(out, key=lambda v: str(v["order_id"]))
    app.run()


def run_alert_router() -> None:
    """Deliver alerts and P1 violations to people: dedupe and throttle per key, then Telegram."""
    from stream_apps.notify import send

    app = make_app("alert-router", offset_reset="latest")

    def route(kind: str):
        def _route(value: dict[str, Any], state) -> None:
            key = value.get("alert_key") or value.get("violation_id") or "unknown"
            now = logic.now_ms()
            if not logic.should_send(state.get(f"sent:{key}"), now):
                return
            state.set(f"sent:{key}", now)
            title = value.get("title") or f"{value.get('rule_id')} {value.get('detail', '')}"
            send(f"[{value.get('severity', '?')}] {title}\n{value.get('detail', '')}", kind=kind)
        return _route

    alerts = app.dataframe(json_topic(app, ALERTS))
    alerts.filter(lambda v: v.get("severity") in ("P1", "P2")).update(route("alert"), stateful=True)

    violations = app.dataframe(json_topic(app, VIOLATIONS))
    violations.filter(lambda v: v.get("severity") == "P1").update(route("violation"), stateful=True)
    log.info("alert-router started")
    app.run()


APPS = {
    "integrity-monitor": run_integrity_monitor,
    "gateway-health": run_gateway_health,
    "trending-detector": run_trending_detector,
    "stock-guard": run_stock_guard,
    "review-enricher": run_review_enricher,
    "rto-scorer": run_rto_scorer,
    "alert-router": run_alert_router,
}
