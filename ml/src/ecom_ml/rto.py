"""COD refusal (RTO) model: train with MLflow registry aliases (challenger / champion)."""

from __future__ import annotations

import logging
from typing import Any

from ecom_ml.features import RTO_FEATURES, rto_features

log = logging.getLogger(__name__)

ORDERS_SQL = """
SELECT o.order_id AS order_id, o.customer_id AS customer_id, o.placed_at AS placed_at,
       o.payment_method AS payment_method, o.status AS status,
       toFloat64(o.total_amount) AS order_total, o.discount_total > 0 AS coupon_used,
       a.division AS division, c.phone_verified AS phone_verified, c.signup_at AS signup_at
FROM silver.orders AS o FINAL
LEFT JOIN silver.addresses AS a FINAL ON a.address_id = o.shipping_address_id
LEFT JOIN silver.customers AS c FINAL ON c.customer_id = o.customer_id
WHERE o._is_deleted = 0
"""
POSITIVE = {"rto"}
NEGATIVE = {"delivered", "return_requested", "returned", "refunded"}


def build_dataset(orders):
    """One row per COD order with a known outcome; history counted strictly before each order."""
    import pandas as pd

    orders = orders.sort_values(["customer_id", "placed_at", "order_id"]).reset_index(drop=True)
    is_rto = (orders["status"] == "rto").astype(int)
    orders["past_orders"] = orders.groupby("customer_id").cumcount()
    orders["past_rto"] = is_rto.groupby(orders["customer_id"]).cumsum() - is_rto
    cod = orders[(orders["payment_method"] == "cod") & orders["status"].isin(POSITIVE | NEGATIVE)].copy()
    feats = [rto_features(
        {"order_total": r.order_total, "placed_at": r.placed_at.to_pydatetime(), "coupon_used": r.coupon_used,
         "division": r.division},
        {"past_orders": r.past_orders, "past_rto": r.past_rto, "phone_verified": r.phone_verified,
         "signup_at": r.signup_at.to_pydatetime() if pd.notna(r.signup_at) else None})
        for r in cod.itertuples(index=False)]
    x = pd.DataFrame(feats, columns=RTO_FEATURES)
    y = cod["status"].isin(POSITIVE).astype(int).to_numpy()
    return x, y, cod["placed_at"].to_numpy()


def precision_at(y_true, scores, top: float = 0.05) -> float:
    import numpy as np

    k = max(1, int(len(scores) * top))
    order = np.argsort(-scores)[:k]
    return float(y_true[order].mean())


def train(model_name: str) -> dict[str, Any]:
    import lightgbm as lgb
    import mlflow
    import numpy as np
    from mlflow import MlflowClient
    from mlflow.models import infer_signature
    from sklearn.metrics import roc_auc_score

    from ecom_ml.data import clickhouse

    orders = clickhouse().query_df(ORDERS_SQL)
    x, y, placed = build_dataset(orders)
    if len(y) < 200 or y.sum() < 10:
        raise ValueError(f"not enough labelled COD orders yet ({len(y)} rows, {int(y.sum())} refusals)")
    cutoff = np.quantile(placed.astype("int64"), 0.8)  # train on the past, test on the most recent 20 %
    train_mask = placed.astype("int64") <= cutoff
    # No class weighting: the ranking (AUC) barely changes, but the score stays a real probability.
    # Ops reads it as "chance this order is refused"; balanced weights pushed every score to ~0.5.
    params = {"n_estimators": 300, "learning_rate": 0.05, "num_leaves": 15, "min_child_samples": 20,
              "verbose": -1}
    model = lgb.LGBMClassifier(**params).fit(x[train_mask], y[train_mask])
    scores = model.predict_proba(x[~train_mask])[:, 1]
    auc = float(roc_auc_score(y[~train_mask], scores))
    p_top = precision_at(y[~train_mask], scores)
    # calibration check: on average the score should match how often orders are really refused
    mean_score, test_refusal_rate = float(scores.mean()), float(y[~train_mask].mean())

    client = MlflowClient()
    try:
        champion = client.get_model_version_by_alias(model_name, "champion")
        champion_auc = client.get_run(champion.run_id).data.metrics.get("auc")
    except Exception:  # noqa: BLE001 - no registered model or alias yet
        champion_auc = None

    mlflow.set_experiment("rto_risk")
    with mlflow.start_run() as active:
        mlflow.log_params({**params, "features": ",".join(RTO_FEATURES), "rows": len(y)})
        mlflow.log_metrics({"auc": auc, "precision_top5": p_top, "refusal_rate": float(y.mean()),
                            "mean_score": mean_score, "test_refusal_rate": test_refusal_rate})
        info = mlflow.lightgbm.log_model(model, artifact_path="model", registered_model_name=model_name,
                                         signature=infer_signature(x.head(50), scores[:50]))
        version = str(info.registered_model_version)
        run_id = active.info.run_id
    client.set_registered_model_alias(model_name, "challenger", version)
    result = {"version": version, "auc": round(auc, 4), "precision_top5": round(p_top, 4),
              "champion_auc": round(champion_auc, 4) if champion_auc is not None else None, "run_id": run_id,
              "rows": len(y), "mean_score": round(mean_score, 4), "test_refusal_rate": round(test_refusal_rate, 4)}
    log.info("trained %s v%s: %s", model_name, version, result)
    return result


def promote(model_name: str) -> dict[str, Any]:
    from mlflow import MlflowClient

    client = MlflowClient()
    challenger = client.get_model_version_by_alias(model_name, "challenger")
    client.set_registered_model_alias(model_name, "champion", challenger.version)
    return {"model": model_name, "version": str(challenger.version), "alias": "champion"}
