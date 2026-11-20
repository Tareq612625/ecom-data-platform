"""COD refusal risk for new orders (rto-scorer).

Features come from ecom_ml.features (shared with training). The model is the MLflow alias
`champion` of `rto_risk`; until one is promoted, a transparent rule-based score is used.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from datetime import UTC, datetime
from typing import Any

from ecom_ml.features import RTO_FEATURES, heuristic_rto_score, rto_features

log = logging.getLogger("stream_apps.scoring")
MODEL_NAME = os.environ.get("RTO_MODEL_NAME", "rto_risk")
CACHE_SECONDS = 600


class RiskScorer:
    def __init__(self) -> None:
        self._model = None
        self._version = "rules-v1"
        self._reload = threading.Event()
        self._reload.set()  # try to load a champion at start
        self._cache: dict[tuple, tuple[float, Any]] = {}
        self._client = None

    # ------------------------------------------------------------------ model
    def request_reload(self, message: dict[str, Any]) -> None:
        if message.get("model") == MODEL_NAME:
            log.info("model update announced: %s", message)
            self._reload.set()

    def _maybe_reload(self) -> None:
        if not self._reload.is_set():
            return
        self._reload.clear()
        try:
            import mlflow
            from mlflow import MlflowClient

            version = MlflowClient().get_model_version_by_alias(MODEL_NAME, "champion").version
            self._model = mlflow.lightgbm.load_model(f"models:/{MODEL_NAME}@champion")
            self._version = f"{MODEL_NAME}-v{version}"
            log.info("loaded %s", self._version)
        except Exception as exc:  # noqa: BLE001 - no champion yet or MLflow down: keep the current scorer
            log.info("no champion model available (%s); using %s", type(exc).__name__, self._version)

    # ------------------------------------------------------------------ lookups
    def _ch(self):
        if self._client is None:
            import clickhouse_connect

            self._client = clickhouse_connect.get_client(
                host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
                port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
                username=os.environ.get("CLICKHOUSE_USER", "bi"),
                password=os.environ.get("CLICKHOUSE_PASSWORD", ""))
        return self._client

    def _cached(self, key: tuple, loader):
        hit = self._cache.get(key)
        if hit and time.monotonic() - hit[0] < CACHE_SECONDS:
            return hit[1]
        value = loader()
        self._cache[key] = (time.monotonic(), value)
        return value

    def _customer(self, customer_id: int, order_id: int) -> dict[str, Any]:
        def load():
            # silver.orders is sorted by order_id, so FINAL + a customer filter merged the whole table
            # (14 s per new customer under load). Counting distinct order ids over all row versions
            # gives the same answer without FINAL: an order counts once, and 'rto' is terminal.
            rows = self._ch().query(
                "SELECT c.phone_verified, c.signup_at, h.past, h.rto "
                "FROM silver.customers AS c FINAL "
                "LEFT JOIN (SELECT customer_id, uniqExact(order_id) AS past, "
                "                  uniqExactIf(order_id, status = 'rto') AS rto "
                "           FROM silver.orders WHERE customer_id = {c:Int64} AND order_id < {o:Int64} "
                "           GROUP BY customer_id) AS h ON h.customer_id = c.customer_id "
                "WHERE c.customer_id = {c:Int64} "
                "SETTINGS join_use_nulls = 0",
                parameters={"c": customer_id, "o": order_id}).result_rows
            if not rows:
                return {"past_orders": 0, "past_rto": 0, "phone_verified": False, "signup_at": None}
            verified, signup, past, rto = rows[0]
            return {"past_orders": past, "past_rto": rto, "phone_verified": verified, "signup_at": signup}
        return self._cached(("customer", customer_id), load)

    def _division(self, address_id: int) -> str | None:
        def load():
            rows = self._ch().query("SELECT division FROM silver.addresses FINAL WHERE address_id = {a:Int64}",
                                    parameters={"a": address_id}).result_rows
            return rows[0][0] if rows else None
        return self._cached(("address", address_id), load)

    # ------------------------------------------------------------------ scoring
    def score(self, order: dict[str, Any]) -> dict[str, Any]:
        self._maybe_reload()
        placed = datetime.fromtimestamp(order["placed_at"] / 1000, tz=UTC).replace(tzinfo=None)
        try:
            customer = self._customer(order["customer_id"], order["order_id"])
            division = self._division(order["shipping_address_id"])
        except Exception as exc:  # noqa: BLE001 - warehouse unreachable: score with what the order says
            log.warning("lookup failed (%s); scoring without history", exc)
            customer, division = {"past_orders": 0, "past_rto": 0}, None
        features = rto_features(
            {"order_total": order["total_amount"], "placed_at": placed,
             "coupon_used": (order.get("discount_total") or 0) > 0, "division": division},
            customer)
        rule_score, reasons = heuristic_rto_score(features)  # reasons explain the score either way
        if self._model is not None:
            import pandas as pd

            risk = float(self._model.predict_proba(pd.DataFrame([features], columns=RTO_FEATURES))[0, 1])
        else:
            risk = rule_score
        return {"order_id": order["order_id"], "customer_id": order["customer_id"],
                "order_total": float(order["total_amount"]), "risk_score": round(risk, 4),
                "model_version": self._version, "top_reasons": ", ".join(reasons),
                "scored_at_ms": int(time.time() * 1000)}
