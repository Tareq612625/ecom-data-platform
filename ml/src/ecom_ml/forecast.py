"""30-day daily unit forecast per (top category × division) with one global LightGBM (MLForecast).

Backtest: rolling weekly windows, WAPE compared with a seasonal-naive baseline (same day last
week). Results: ml.forecast_daily, ml.forecast_accuracy, and an MLflow run with params/metrics.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any

log = logging.getLogger(__name__)

HISTORY_SQL = """
SELECT toDate(toTimeZone(f.placed_at, 'Asia/Dhaka')) AS ds,
       concat(p.top_category, '|', ifNull(f.division, 'Unknown')) AS unique_id,
       toFloat64(sum(f.quantity)) AS y
FROM gold.fact_order_line AS f
INNER JOIN gold.dim_product AS p ON p.sku_id = f.product_key
WHERE f.order_status != 'cancelled' AND f.placed_at >= now() - INTERVAL 180 DAY
GROUP BY ds, unique_id
"""
CAMPAIGN_SQL = """
SELECT toDate(toTimeZone(starts_at, 'Asia/Dhaka')) AS start_day,
       toDate(toTimeZone(ends_at, 'Asia/Dhaka')) AS end_day,
       toFloat64(discount_pct) AS discount_pct
FROM gold.dim_campaign
"""


def wape(actual, predicted) -> float:
    actual_sum = float(abs(actual).sum())
    return float(abs(actual - predicted).sum()) / actual_sum if actual_sum else 0.0


def to_days(values):
    """Dates as pandas timestamps at day resolution (ClickHouse sends Date as datetime64[s])."""
    import pandas as pd

    return pd.to_datetime(values).astype("datetime64[ns]").dt.normalize()


def campaign_frame(client, days):
    import pandas as pd

    campaigns = client.query_df(CAMPAIGN_SQL)
    starts, ends = to_days(campaigns["start_day"]), to_days(campaigns["end_day"])
    rows = []
    for day in days:
        ts = pd.Timestamp(day)
        active = campaigns[(starts <= ts) & (ends >= ts)]
        discount = float(active.discount_pct.max()) if len(active) else 0.0
        rows.append({"ds": ts, "campaign_discount": discount,
                     "is_weekend": float(day.weekday() in (4, 5)), "month_end": float(day.day >= 25)})
    frame = pd.DataFrame(rows)
    frame["ds"] = to_days(frame["ds"])
    return frame


def run(horizon: int = 30, backtest_weeks: int = 4) -> dict[str, Any]:
    import lightgbm as lgb
    import mlflow
    import pandas as pd
    from mlforecast import MLForecast
    from mlforecast.lag_transforms import RollingMean

    from ecom_ml.data import clickhouse

    client = clickhouse()
    history = client.query_df(HISTORY_SQL)
    if history.empty:
        return {"status": "no data"}
    # one date type everywhere: a [s] vs [ns] mismatch makes the reindex below miss every row
    history["ds"] = to_days(history["ds"])
    # complete every series with zero-sales days
    full_index = pd.MultiIndex.from_product(
        [history.unique_id.unique(), pd.date_range(history.ds.min(), history.ds.max(), freq="D")],
        names=["unique_id", "ds"])
    df = history.set_index(["unique_id", "ds"]).reindex(full_index, fill_value=0.0).reset_index()
    last_day = df.ds.max().date()
    days = [df.ds.min().date() + timedelta(days=i) for i in range((last_day - df.ds.min().date()).days + horizon + 1)]
    exog = campaign_frame(client, days)
    df = df.merge(exog, on="ds", how="left")

    params = {"n_estimators": 300, "learning_rate": 0.05, "num_leaves": 31, "min_child_samples": 5, "verbose": -1}
    fcst = MLForecast(
        models={"lgbm": lgb.LGBMRegressor(**params)},
        freq="D",
        lags=[1, 7, 14, 28],
        lag_transforms={7: [RollingMean(window_size=7)]},
        date_features=["dayofweek", "day"],
    )

    cv = fcst.cross_validation(df, n_windows=backtest_weeks, h=7, step_size=7, static_features=[])
    seasonal = df[["unique_id", "ds", "y"]].copy()
    seasonal["ds"] = seasonal["ds"] + pd.Timedelta(days=7)
    cv = cv.merge(seasonal.rename(columns={"y": "naive"}), on=["unique_id", "ds"], how="left").fillna({"naive": 0.0})
    model_wape = wape(cv["y"], cv["lgbm"].clip(lower=0))
    baseline_wape = wape(cv["y"], cv["naive"])
    resid_std = (cv["y"] - cv["lgbm"]).groupby(cv["unique_id"]).std().fillna(0.0)

    fcst.fit(df, static_features=[])
    future = exog[exog.ds > pd.Timestamp(last_day)]
    future_x = pd.concat([future.assign(unique_id=uid) for uid in df.unique_id.unique()], ignore_index=True)
    pred = fcst.predict(h=horizon, X_df=future_x)
    pred["yhat"] = pred["lgbm"].clip(lower=0)
    pred["std"] = pred["unique_id"].map(resid_std).fillna(0.0)

    mlflow.set_experiment("demand_forecast")
    with mlflow.start_run() as active:
        mlflow.log_params({**params, "horizon": horizon, "series": df.unique_id.nunique(), "lags": "1,7,14,28"})
        mlflow.log_metrics({"wape": model_wape, "baseline_wape": baseline_wape})
        version = active.info.run_id[:12]

    run_date = date.today()
    category = pred["unique_id"].str.split("|").str[0]
    division = pred["unique_id"].str.split("|").str[1]
    rows = [[run_date, d.date(), c, v, float(y), float(max(0.0, y - 1.28 * s)), float(y + 1.28 * s), version]
            for d, c, v, y, s in zip(pred["ds"], category, division, pred["yhat"], pred["std"], strict=True)]
    client.insert("forecast_daily", rows, database="ml",
                  column_names=["run_date", "forecast_date", "top_category", "division", "yhat", "yhat_lo",
                                "yhat_hi", "model_version"])
    accuracy = cv.groupby("unique_id").apply(
        lambda g: pd.Series({"wape": wape(g["y"], g["lgbm"].clip(lower=0)), "bias": float((g["lgbm"] - g["y"]).mean()),
                             "baseline_wape": wape(g["y"], g["naive"])}), include_groups=False).reset_index()
    accuracy_rows = accuracy[["unique_id", "wape", "bias", "baseline_wape"]].itertuples(index=False)
    client.insert("forecast_accuracy",
                  [[run_date, uid.split("|")[0], uid.split("|")[1], float(w), float(b), float(bw), version]
                   for uid, w, b, bw in accuracy_rows],
                  database="ml",
                  column_names=["evaluated_on", "top_category", "division", "wape", "bias", "baseline_wape",
                                "model_version"])
    log.info("forecast written: %d rows, WAPE %.3f vs naive %.3f", len(rows), model_wape, baseline_wape)
    return {"wape": round(model_wape, 4), "baseline_wape": round(baseline_wape, 4),
            "series": int(df.unique_id.nunique()), "rows_written": len(rows), "model_version": version}
