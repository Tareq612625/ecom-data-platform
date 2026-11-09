"""Feature definitions shared by training (batch, ml image) and serving (rto-scorer stream app).

Only the *data access* differs between the two (pandas history vs ClickHouse lookups); the
transformation from raw facts to model inputs lives here once, so training and serving can't drift.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

RTO_FEATURES = [
    "order_total",
    "log_order_total",
    "first_order",
    "past_orders",
    "past_rto_rate",
    "phone_verified",
    "is_dhaka",
    "night_order",
    "account_age_days",
    "coupon_used",
]

DHAKA = timedelta(hours=6)


def rto_features(order: dict[str, Any], customer: dict[str, Any]) -> dict[str, float]:
    """order: order_total, placed_at (UTC datetime), coupon_used, division.
    customer: past_orders, past_rto (both counted *before* this order), phone_verified, signup_at."""
    import math

    placed_at: datetime = order["placed_at"]
    past_orders = int(customer.get("past_orders") or 0)
    past_rto = int(customer.get("past_rto") or 0)
    signup_at = customer.get("signup_at") or placed_at
    total = float(order.get("order_total") or 0)
    return {
        "order_total": total,
        "log_order_total": math.log1p(max(total, 0.0)),
        "first_order": float(past_orders == 0),
        "past_orders": float(past_orders),
        "past_rto_rate": past_rto / past_orders if past_orders else 0.0,
        "phone_verified": float(bool(customer.get("phone_verified"))),
        "is_dhaka": float(order.get("division") == "Dhaka"),
        "night_order": float((placed_at + DHAKA).hour < 6),
        "account_age_days": max(0.0, (placed_at - signup_at).total_seconds() / 86400),
        "coupon_used": float(bool(order.get("coupon_used"))),
    }


def heuristic_rto_score(features: dict[str, float]) -> tuple[float, list[str]]:
    """Fallback before the first model is promoted: transparent rules, same features."""
    score, reasons = 0.05, []
    rules = [
        (features["first_order"] == 1, 0.08, "first order"),
        (features["order_total"] > 5000, 0.06, "high value"),
        (features["phone_verified"] == 0, 0.05, "phone not verified"),
        (features["is_dhaka"] == 0, 0.03, "outside Dhaka"),
        (features["night_order"] == 1, 0.04, "placed at night"),
        (features["past_rto_rate"] > 0.3, 0.15, "refused before"),
    ]
    for hit, weight, reason in rules:
        if hit:
            score += weight
            reasons.append(reason)
    return min(score, 0.99), reasons


def bd_calendar_features(day) -> dict[str, float]:
    """Bangladesh weekend (Friday, Saturday) and month-end salary effect for the forecast."""
    return {"is_weekend": float(day.weekday() in (4, 5)), "month_end": float(day.day >= 25)}
