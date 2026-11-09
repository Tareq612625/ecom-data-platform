"""
### Switch the simulated store into a scenario

Sends a control message to the storefront on Kafka `control.simulator.v1`. The scenario ends by
itself after `duration_minutes` and the store returns to normal.

| Scenario | What changes | Use it to test |
|---|---|---|
| `campaign_11_11` | ×10 orders, +15 % discount | freshness and lag under load, trending products |
| `bkash_outage` | bKash payments succeed 25 % of the time | payment-gateway alerts |
| `courier_delay` | two couriers 2–3× slower | delivery SLA monitoring |
| `dq_chaos` | ×10 injected data-quality faults | data-quality rules and reconciliation |
| `quiet` | no injected faults | clean baselines |
| `normal` | back to normal now | |
"""

from __future__ import annotations

from airflow.providers.apache.kafka.operators.produce import ProduceToTopicOperator
from airflow.sdk import DAG, Param

from ecom.defaults import START, default_args
from ecom.streaming import CONTROL_TOPIC

with DAG(
    dag_id="run_scenario",
    schedule=None,
    start_date=START,
    catchup=False,
    default_args=default_args(retries=1),
    tags=["source", "simulation"],
    doc_md=__doc__,
    params={
        "scenario": Param("campaign_11_11", type="string",
                          enum=["campaign_11_11", "bkash_outage", "courier_delay", "dq_chaos", "quiet", "normal"]),
        "duration_minutes": Param(30, type="integer", minimum=1, maximum=24 * 60),
    },
) as dag:
    ProduceToTopicOperator(
        task_id="send_scenario",
        kafka_config_id="kafka_default",
        topic=CONTROL_TOPIC,
        producer_function="ecom.streaming.json_message",
        producer_function_kwargs={
            "key": "storefront",
            "value": {
                "command": "scenario",
                "scenario": "{{ params.scenario }}",
                "duration_minutes": "{{ params.duration_minutes }}",
            },
        },
    )
