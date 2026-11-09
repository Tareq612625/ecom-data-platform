"""
### Weekly COD-refusal (RTO) model: train, compare, promote

1. `train` a LightGBM classifier on COD orders with known outcomes; MLflow registers it as a
   new version with the alias `challenger`.
2. **Branch:** promote automatically if it beats the `champion` by ≥ 0.02 AUC (or there is no
   champion yet); otherwise a person decides in Airflow (*Required actions*).
3. `promote` moves the `champion` alias to the challenger; `announce` publishes on
   `ml.model_updates.v1`, and the `rto-scorer` stream app loads it without a restart.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.apache.kafka.operators.produce import ProduceToTopicOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import DAG, task

from ecom.assets import ML_RTO_MODEL
from ecom.defaults import START, default_args
from ecom.ml import last_json, ml_task

MODEL = "rto_risk"

with DAG(
    dag_id="ml_rto_model",
    schedule="0 3 * * 0",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=1, execution_timeout=timedelta(minutes=45)),
    tags=["ml", "rto"],
    doc_md=__doc__,
) as dag:
    train = ml_task("train", f"train-rto --model-name {MODEL}")

    @task
    def summarize(ti=None) -> dict:
        result = last_json(ti.xcom_pull(task_ids="train"))
        if "auc" not in result:
            raise ValueError(f"training did not report an AUC: {result}")
        return result

    @task.branch
    def compare(result: dict) -> str:
        champion = result.get("champion_auc")
        if champion is None or result["auc"] >= champion + 0.02:
            return "auto_promote"
        return "approve"

    auto_promote = EmptyOperator(task_id="auto_promote")

    approve = ApprovalOperator(
        task_id="approve",
        subject="Promote RTO model version {{ ti.xcom_pull('summarize')['version'] }}?",
        body=(
            "The new model is not clearly better than the current champion.\n\n"
            "* challenger AUC: **{{ ti.xcom_pull('summarize')['auc'] }}**\n"
            "* champion AUC: **{{ ti.xcom_pull('summarize')['champion_auc'] }}**\n"
            "* precision in the riskiest 5 %: {{ ti.xcom_pull('summarize')['precision_top5'] }}\n\n"
            "Approve to make it the champion, reject to keep the current one."
        ),
        response_timeout=timedelta(days=3),
        execution_timeout=timedelta(days=3, minutes=5),
    )

    promote = ml_task("promote", f"promote-rto --model-name {MODEL}", trigger_rule="none_failed_min_one_success")

    @task
    def promoted_version(ti=None) -> str:
        return str(last_json(ti.xcom_pull(task_ids="promote")).get("version", "unknown"))

    version = promoted_version()

    announce = ProduceToTopicOperator(
        task_id="announce",
        kafka_config_id="kafka_default",
        topic="ml.model_updates.v1",
        producer_function="ecom.streaming.json_message",
        producer_function_kwargs={
            "key": MODEL,
            "value": {"model": MODEL, "alias": "champion", "version": "{{ ti.xcom_pull('promoted_version') }}"},
        },
        outlets=[ML_RTO_MODEL],
    )

    summary = summarize()
    train >> summary
    compare(summary) >> [auto_promote, approve] >> promote >> version >> announce
