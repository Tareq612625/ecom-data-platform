"""Pure decision logic of the stream apps — no Kafka here, so every rule is unit-tested.

The Quix Streams wiring lives in the per-app modules; they call these functions.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from typing import Any

# ---------------------------------------------------------------------------- integrity (DQ-002, DQ-007)
# The order state machine (docs/02-data-model.md §5); keep in step with storefront/domain.py
ALLOWED_TRANSITIONS: frozenset[tuple[str, str]] = frozenset({
    ("", "placed"),
    ("placed", "payment_pending"), ("placed", "confirmed"), ("placed", "cancelled"),
    ("payment_pending", "paid"), ("payment_pending", "cancelled"),
    ("paid", "confirmed"), ("paid", "cancelled"),
    ("confirmed", "packed"), ("confirmed", "cancelled"),
    ("packed", "shipped"), ("shipped", "out_for_delivery"),
    ("out_for_delivery", "delivered"), ("out_for_delivery", "delivery_failed"),
    ("delivery_failed", "out_for_delivery"), ("delivery_failed", "rto"),
    ("delivered", "return_requested"), ("return_requested", "returned"),
    ("returned", "refunded"), ("cancelled", "refunded"), ("rto", "refunded"),
})


def now_ms() -> int:
    return int(time.time() * 1000)


def violation(rule_id: str, severity: str, ref: str, order_id: int | None, amount: float | None,
              detail: str) -> dict[str, Any]:
    return {"violation_id": f"{rule_id}:{ref}", "rule_id": rule_id, "severity": severity, "ref": ref,
            "order_id": order_id, "amount": amount, "detail": detail, "source": "integrity-monitor",
            "detected_at_ms": now_ms()}


def check_transition(row: dict[str, Any]) -> dict[str, Any] | None:
    """DQ-007 for one order_status_history row."""
    pair = (row.get("from_status") or "", row["to_status"])
    if pair in ALLOWED_TRANSITIONS:
        return None
    return violation("DQ-007", "P2", str(row["history_id"]), row["order_id"], 0.0,
                     f"{pair[0] or 'none'} -> {pair[1]}")


def track_capture(captured: list[int], row: dict[str, Any]) -> tuple[list[int], dict[str, Any] | None]:
    """DQ-002: remember captured payment ids of one order; flag the moment a second one appears."""
    payment_id = int(row["payment_id"])
    if payment_id in captured:
        return captured, None
    captured = [*captured, payment_id]
    if len(captured) == 2:
        return captured, violation("DQ-002", "P1", str(row["order_id"]), row["order_id"], float(row["amount"]),
                                   f"second captured payment {row.get('gateway_txn_id')} on one order")
    return captured, None


# ---------------------------------------------------------------------------- alerts
def alert(alert_type: str, severity: str, key: str, title: str, detail: str,
          value: float | None = None, threshold: float | None = None) -> dict[str, Any]:
    raised = now_ms()
    return {"alert_id": f"{alert_type}:{key}:{raised // 60000}", "alert_type": alert_type, "severity": severity,
            "alert_key": f"{alert_type}:{key}", "title": title, "detail": detail, "value": value,
            "threshold": threshold, "raised_at_ms": raised}


@dataclass
class Baseline:
    """Exponentially weighted moving average, kept in app state as a dict."""

    mean: float = 0.0
    samples: int = 0
    alpha: float = 0.2

    def update(self, value: float) -> None:
        self.mean = value if self.samples == 0 else self.alpha * value + (1 - self.alpha) * self.mean
        self.samples += 1

    def to_dict(self) -> dict[str, float]:
        return {"mean": self.mean, "samples": self.samples}

    @classmethod
    def from_dict(cls, raw: dict[str, float] | None) -> Baseline:
        return cls(**raw) if raw else cls()


def evaluate_gateway_window(window: dict[str, Any], baseline: Baseline, min_attempts: int = 10,
                            floor: float = 0.15, factor: float = 3.0) -> dict[str, Any] | None:
    """Outage when the failure rate is above max(floor, factor × usual rate) with enough attempts."""
    value = window["value"]
    attempts, failures = value["attempts"], value["failures"]
    rate = failures / attempts if attempts else 0.0
    threshold = max(floor, factor * baseline.mean) if baseline.samples >= 3 else max(floor, 0.3)
    if attempts >= min_attempts and rate > threshold:
        return alert("payment_gateway", "P1", value["gateway"], f"{value['gateway']} payments failing",
                     f"{failures}/{attempts} attempts failed in 5 min ({rate:.0%}, usual {baseline.mean:.0%})",
                     round(rate, 4), round(threshold, 4))
    baseline.update(rate)  # learn only from normal windows
    return None


TREND_WEIGHTS = {"product_view": 1.0, "add_to_cart": 3.0, "checkout_start": 5.0}


def trend_points(event: dict[str, Any]) -> dict[str, Any] | None:
    weight = TREND_WEIGHTS.get(event.get("event_type", ""))
    if not weight or event.get("sku_id") is None:
        return None
    kind = event["event_type"]
    return {"sku_id": event["sku_id"], "score": weight, "views": int(kind == "product_view"),
            "carts": int(kind == "add_to_cart"), "orders": int(kind == "checkout_start")}


def evaluate_trend(window: dict[str, Any], baseline: Baseline, min_score: float = 20.0,
                   ratio: float = 3.0) -> dict[str, Any] | None:
    """A SKU trends when its window score is ≥ ratio × its usual score and above a volume floor."""
    value = window["value"]
    usual = baseline.mean if baseline.samples >= 3 else 0.0
    trend_ratio = value["score"] / usual if usual else float("inf")
    trending = value["score"] >= min_score and trend_ratio >= ratio
    baseline.update(value["score"])
    if not trending:
        return None
    return {"sku_id": value["sku_id"], "window_start_ms": window["start"], "window_end_ms": window["end"],
            "views": value["views"], "carts": value["carts"], "orders": value["orders"],
            "score": value["score"], "baseline": round(usual, 3),
            "ratio": round(trend_ratio if trend_ratio != float("inf") else 99.0, 3)}


def check_stock(row: dict[str, Any], alerted: bool, low: int = 10) -> tuple[bool, dict[str, Any] | None]:
    """Low-stock alert once per dip; re-arms when stock is back above 2 × the threshold."""
    available = int(row["on_hand"]) - int(row["reserved"])
    key = f"{row['sku_id']}@{row['warehouse_id']}"
    if available < low and not alerted:
        return True, alert("low_stock", "P2", key, f"SKU {row['sku_id']} almost out of stock",
                           f"{available} available in warehouse {row['warehouse_id']}", available, low)
    if available >= 2 * low:
        return False, None
    return alerted, None


def should_send(last_sent_ms: int | None, now: int, every_ms: int = 15 * 60 * 1000) -> bool:
    """Alert throttling: at most one notification per key per 15 minutes."""
    return last_sent_ms is None or now - last_sent_ms >= every_ms


# ---------------------------------------------------------------------------- reviews (Bangla, English, Banglish)
BANGLA = re.compile(r"[ঀ-৿]")
BANGLISH_WORDS = {"khub", "valo", "bhalo", "onek", "hoise", "hoyeche", "paisi", "chilo", "mone", "hocche",
                  "thik", "ache", "dam", "vul", "pathaise", "vanga", "obosthay", "jinish", "moto", "ta"}
LEXICON = {
    "positive": {"excellent", "great", "fast", "original", "good", "valo", "bhalo", "khub", "well",
                 "ভালো", "দ্রুত", "চমৎকার", "সুন্দর"},
    "negative": {"late", "wrong", "fake", "damaged", "broken", "bad", "vul", "vanga", "noshto",
                 "দেরিতে", "দেরি", "ভুল", "নকল", "ভাঙা", "খারাপ"},
}
ASPECTS = {
    "delivery": {"delivery", "ডেলিভারি", "late", "fast", "দেরিতে", "দ্রুত"},
    "quality": {"quality", "মান", "motamuti", "valo", "ভালো"},
    "authenticity": {"fake", "original", "নকল"},
    "size": {"size", "সাইজ"},
    "packaging": {"packing", "packaging", "packed", "প্যাকেজিং"},
    "price": {"price", "dam", "দাম", "value"},
    "damage": {"damaged", "vanga", "ভাঙা", "broken"},
}
TOKEN = re.compile(r"[\wঀ-৿]+")


def detect_language(text: str) -> str:
    if BANGLA.search(text):
        return "bn"
    words = {w.lower() for w in TOKEN.findall(text)}
    return "banglish" if len(words & BANGLISH_WORDS) >= 2 else "en"


def enrich_review(row: dict[str, Any]) -> dict[str, Any]:
    """Language, sentiment (lexicon blended with the star rating) and complaint aspects."""
    text = row.get("body") or ""
    words = {w.lower() for w in TOKEN.findall(text)}
    pos = len(words & LEXICON["positive"])
    neg = len(words & LEXICON["negative"])
    lexical = (pos - neg) / max(1, pos + neg)
    rating = int(row.get("rating") or 3)
    score = round(0.6 * lexical + 0.4 * (rating - 3) / 2, 3)
    sentiment = "positive" if score > 0.2 else "negative" if score < -0.2 else "neutral"
    aspects = sorted(name for name, keys in ASPECTS.items() if words & keys)
    return {"review_id": row["review_id"], "product_id": row["product_id"], "rating": rating,
            "language": detect_language(text), "sentiment": sentiment, "sentiment_score": score,
            "aspects": ",".join(aspects), "enriched_at_ms": now_ms()}


def evaluate_review_window(window: dict[str, Any], alerted: bool, min_negative: int = 5,
                           share: float = 0.5) -> tuple[bool, dict[str, Any] | None]:
    value = window["value"]
    negative_share = value["negative"] / value["total"] if value["total"] else 0.0
    if not alerted and value["negative"] >= min_negative and negative_share >= share:
        return True, alert("review_spike", "P2", str(value["product_id"]),
                           f"Negative reviews piling up on product {value['product_id']}",
                           f"{value['negative']} of {value['total']} reviews today are negative",
                           round(negative_share, 3), share)
    return alerted, None
