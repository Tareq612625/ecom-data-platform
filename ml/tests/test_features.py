from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from ecom_ml.features import RTO_FEATURES, heuristic_rto_score, rto_features

PLACED = datetime(2026, 11, 9, 20, 0)  # 02:00 Dhaka -> a night order


def test_feature_vector_has_every_feature_in_order():
    features = rto_features({"order_total": 6500, "placed_at": PLACED, "coupon_used": True, "division": "Sylhet"},
                            {"past_orders": 4, "past_rto": 2, "phone_verified": False,
                             "signup_at": PLACED - timedelta(days=10)})
    assert list(features) == RTO_FEATURES
    assert features["past_rto_rate"] == 0.5
    assert features["night_order"] == 1.0 and features["is_dhaka"] == 0.0
    assert features["account_age_days"] == pytest.approx(10.0)


def test_first_order_has_no_history():
    features = rto_features({"order_total": 900, "placed_at": PLACED, "division": "Dhaka"}, {})
    assert features["first_order"] == 1.0 and features["past_rto_rate"] == 0.0


def test_heuristic_ranks_risky_orders_higher():
    risky = rto_features({"order_total": 9000, "placed_at": PLACED, "division": "Rangpur"},
                         {"past_orders": 3, "past_rto": 2, "phone_verified": False})
    safe = rto_features({"order_total": 400, "placed_at": PLACED + timedelta(hours=8), "division": "Dhaka"},
                        {"past_orders": 10, "past_rto": 0, "phone_verified": True})
    assert heuristic_rto_score(risky)[0] > heuristic_rto_score(safe)[0]


def test_training_history_only_counts_earlier_orders():
    pd = pytest.importorskip("pandas")
    from ecom_ml.rto import build_dataset

    orders = pd.DataFrame({
        "order_id": [1, 2, 3],
        "customer_id": [5, 5, 5],
        "placed_at": pd.to_datetime(["2026-10-01", "2026-10-05", "2026-10-09"]),
        "payment_method": ["cod", "cod", "cod"],
        "status": ["rto", "delivered", "rto"],
        "order_total": [1000.0, 2000.0, 3000.0],
        "coupon_used": [False, True, False],
        "division": ["Dhaka", "Dhaka", "Dhaka"],
        "phone_verified": [True, True, True],
        "signup_at": pd.to_datetime(["2026-09-01"] * 3),
    })
    x, y, _ = build_dataset(orders)
    assert list(y) == [1, 0, 1]
    assert list(x["past_orders"]) == [0, 1, 2]
    assert list(x["past_rto_rate"]) == [0.0, 1.0, 0.5]  # an order's own outcome is never its feature
