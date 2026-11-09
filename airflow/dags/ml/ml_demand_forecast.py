"""
### 30-day sales forecast per category and division

Runs after finance publishes (asset `gold.finance_daily`). Trains one global LightGBM model with
MLForecast on daily units, backtests it against a seasonal-naive baseline (same day last week),
logs everything to MLflow and writes `ml.forecast_daily` and `ml.forecast_accuracy`. The forecast
feeds `gold.stockout_risk`, and `reverse_etl_ops` turns that into restock recommendations.

Runs in the `ecom-ml` image (DockerOperator), not in the Airflow image.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.assets import GOLD_FINANCE, ML_FORECAST
from ecom.defaults import START, default_args
from ecom.ml import last_json, ml_task

with DAG(
    dag_id="ml_demand_forecast",
    schedule=[GOLD_FINANCE],
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=1, execution_timeout=timedelta(minutes=45)),
    tags=["ml", "forecast"],
    doc_md=__doc__,
) as dag:
    train_and_forecast = ml_task("train_and_forecast", "forecast --horizon 30 --backtest-weeks 4")

    @task(outlets=[ML_FORECAST])
    def check(ti=None) -> dict:
        result = last_json(ti.xcom_pull(task_ids="train_and_forecast"))
        if result.get("wape") is not None and result.get("baseline_wape") is not None \
                and result["wape"] > result["baseline_wape"]:
            from ecom.callbacks import _send

            _send(f"Forecast is worse than the naive baseline: WAPE {result['wape']:.3f} "
                  f"vs {result['baseline_wape']:.3f}. Forecast published, review the model.")
        return result

    train_and_forecast >> check()
