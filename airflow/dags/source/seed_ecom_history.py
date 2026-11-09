"""
### Seed the store and switch on CDC

Loads N days of simulated marketplace history into `ecom_oltp` (SQL Server 2022), enables CDC
on all 27 tables and registers the Debezium connector, so the history streams to ClickHouse
through the same path as live data (the connector's initial snapshot is the backfill).

```
check_state ─┬─ already_seeded
             └─ approve (human) ─ pause_simulator ─ reset_downstream ─ cdc_disable ─ seed ─ cdc_enable
                  ─ register_cdc_connector ─ wait_connector_running ─ publish ─ resume_simulator (teardown)
```

* Refuses to reload a store that is already streaming unless `reset=true`, and even then a
  person must approve: the run drops every store table, the CDC topics and the bronze/silver data.
* `resume_simulator` is a teardown: the simulator restarts even if a step fails.

Docs: docs/04-airflow.md §3, docs/03-streaming.md §1.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.apache.kafka.operators.produce import ProduceToTopicOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import DAG, Asset, Param, task

from ecom.defaults import START, default_args
from ecom.storefront import storefront_task
from ecom.streaming import CDC_TOPIC_PREFIX, CONTROL_TOPIC, SCHEMA_HISTORY_TOPIC, SOURCE_CONNECTOR

OLTP_SEEDED = Asset("oltp.ecom_oltp")

with DAG(
    dag_id="seed_ecom_history",
    schedule=None,
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=1),
    tags=["source", "cdc", "tier1"],
    doc_md=__doc__,
    params={
        "days": Param(60, type="integer", minimum=7, maximum=180, description="Days of history to simulate"),
        "orders_per_day": Param(300, type="integer", minimum=50, maximum=3000, description="Average orders per day"),
        "customers": Param(10_000, type="integer", minimum=500, maximum=100_000),
        "chaos_multiplier": Param(1.0, type="number", minimum=0, maximum=50,
                                  description="Scale of injected data-quality faults (0 = none, 1 = realistic)"),
        "reset": Param(False, type="boolean", description="Reload even if the store is already streaming"),
    },
) as dag:

    @task.branch
    def check_state(params: dict) -> str:
        from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

        hook = MsSqlHook(mssql_conn_id="oltp_read")
        cdc = hook.get_first("SELECT CAST(is_cdc_enabled AS int) FROM sys.databases WHERE name = DB_NAME()")
        orders = hook.get_first("SELECT COUNT_BIG(*) FROM dbo.orders")
        streaming = bool(cdc and cdc[0]) and bool(orders and orders[0])
        if streaming and not params["reset"]:
            return "already_seeded"
        return "approve"

    already_seeded = EmptyOperator(
        task_id="already_seeded",
        doc_md="Store already seeded and streaming; set reset=true to reload.",
    )

    approve = ApprovalOperator(
        task_id="approve",
        subject="Reload the store database ecom_oltp?",
        body=(
            "This run **drops every table in `ecom_oltp`**, the CDC topics and the bronze/silver data, then "
            "loads {{ params.days }} days of history (~{{ params.orders_per_day }} orders/day, "
            "{{ params.customers }} customers, chaos ×{{ params.chaos_multiplier }}).\n\n"
            "Approve to continue, reject to stop."
        ),
        response_timeout=timedelta(hours=8),
        execution_timeout=timedelta(hours=8, minutes=5),
    )

    pause_simulator = ProduceToTopicOperator(
        task_id="pause_simulator",
        kafka_config_id="kafka_default",
        topic=CONTROL_TOPIC,
        producer_function="ecom.streaming.json_message",
        producer_function_kwargs={"key": "storefront", "value": {"command": "pause"}},
    )

    @task
    def reset_downstream() -> dict:
        """Remove the old CDC pipeline state so the new history snapshots cleanly."""
        from ecom.hooks.clickhouse import ClickHouseHook
        from ecom.hooks.kafka_connect import KafkaConnectHook
        from ecom.streaming import delete_topics

        KafkaConnectHook().remove_with_offsets(SOURCE_CONNECTOR)
        topics = delete_topics(CDC_TOPIC_PREFIX, extra=(SCHEMA_HISTORY_TOPIC,))
        ch = ClickHouseHook()
        tables = ch.rows(
            "SELECT database, name FROM system.tables "
            "WHERE (database = 'bronze' AND name LIKE '%\\_cdc') "
            "   OR (database = 'silver' AND engine LIKE '%MergeTree')"
        )
        for database, name in tables:
            ch.command(f"TRUNCATE TABLE {database}.`{name}`")
        return {"deleted_topics": len(topics), "truncated_tables": len(tables)}

    cdc_disable = storefront_task("cdc_disable", "cdc-disable")
    seed = storefront_task(
        "seed",
        "seed --days {{ params.days }} --orders-per-day {{ params.orders_per_day }} "
        "--customers {{ params.customers }} --chaos-multiplier {{ params.chaos_multiplier }}",
        execution_timeout=timedelta(minutes=60),
    )
    cdc_enable = storefront_task("cdc_enable", "cdc-enable")

    @task
    def register_cdc_connector() -> str:
        from ecom.hooks.kafka_connect import KafkaConnectHook
        from ecom.streaming import source_connector_config

        KafkaConnectHook().put_config(SOURCE_CONNECTOR, source_connector_config())
        return SOURCE_CONNECTOR

    @task.sensor(poke_interval=15, timeout=900, mode="reschedule")
    def wait_connector_running(name: str) -> bool:
        from ecom.hooks.kafka_connect import KafkaConnectHook

        hook = KafkaConnectHook()
        status = hook.status(name)
        if status is None:
            return False
        if hook.failing(status):
            raise RuntimeError(f"{name} failed: {status}")
        tasks = status.get("tasks", [])
        return status["connector"]["state"] == "RUNNING" and bool(tasks) and all(t["state"] == "RUNNING" for t in tasks)

    @task(outlets=[OLTP_SEEDED])
    def publish(ti=None) -> dict:
        """Emit the asset; the seed container printed its summary as JSON on its last line."""
        import json

        raw = ti.xcom_pull(task_ids="seed")
        try:
            summary = json.loads(raw) if isinstance(raw, (str, bytes)) else (raw or {})
        except ValueError:
            summary = {"seed_output": str(raw)[:500]}
        summary.pop("tables", None)  # keep the XCom small
        return summary

    resume_simulator = ProduceToTopicOperator(
        task_id="resume_simulator",
        kafka_config_id="kafka_default",
        topic=CONTROL_TOPIC,
        producer_function="ecom.streaming.json_message",
        producer_function_kwargs={"key": "storefront", "value": {"command": "resume"}},
    )

    branch = check_state()
    branch >> [already_seeded, approve]
    connector = register_cdc_connector()
    (
        approve
        >> pause_simulator
        >> reset_downstream()
        >> cdc_disable
        >> seed
        >> cdc_enable
        >> connector
    )
    wait_connector_running(connector) >> publish() >> resume_simulator.as_teardown(setups=pause_simulator)
