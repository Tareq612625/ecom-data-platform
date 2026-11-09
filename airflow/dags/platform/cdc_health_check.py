"""
### Keep the CDC pipeline healthy

Every 5 minutes: read the status of every Kafka Connect connector, restart failed connectors
and tasks once, then verify. A connector still failing after three checks fails the run, which
notifies on-call (Telegram). Kafka Connect never restarts failed tasks by itself, so without
this DAG one bad moment (ClickHouse restarting, a network blip) stops ingestion silently.

Also counts records waiting in the dead-letter topics (rule **DQ-016**).

Skips quietly until the first connector is registered.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.defaults import START, default_args

with DAG(
    dag_id="cdc_health_check",
    schedule="*/5 * * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    default_args=default_args(retries=0, execution_timeout=timedelta(minutes=3)),
    tags=["platform", "cdc", "tier1"],
    doc_md=__doc__,
) as dag:

    @task.short_circuit
    def connectors_registered() -> bool:
        from ecom.hooks.kafka_connect import KafkaConnectHook

        return bool(KafkaConnectHook().connectors())

    @task
    def restart_failed() -> dict[str, str]:
        from ecom.hooks.kafka_connect import KafkaConnectHook

        hook = KafkaConnectHook()
        report = {}
        for name in hook.connectors():
            status = hook.status(name) or {"connector": {"state": "MISSING"}, "tasks": []}
            if hook.failing(status):
                hook.restart_failed(name)
                report[name] = "restarted: " + ", ".join(hook.failing(status))
            else:
                report[name] = status["connector"]["state"]
        return report

    @task(retries=3, retry_delay=timedelta(seconds=30), retry_exponential_backoff=False)
    def verify(report: dict[str, str]) -> dict[str, str]:
        from ecom.hooks.kafka_connect import KafkaConnectHook

        hook = KafkaConnectHook()
        still_failing = {name: hook.failing(hook.status(name) or {"connector": {"state": "FAILED"}})
                         for name in report}
        still_failing = {k: v for k, v in still_failing.items() if v}
        if still_failing:
            raise RuntimeError(f"connectors still failing after restart: {still_failing}")
        return report

    @task
    def dead_letters() -> dict[str, int]:
        """DQ-016: records that failed deserialization or schema checks wait in a DLQ."""
        from ecom.dq import record, rule_by_id
        from ecom.streaming import dlq_depth

        depth = dlq_depth()
        rows = [{"ref": topic, "order_id": None, "amount": 0, "detail": f"{count} records in {topic}"}
                for topic, count in depth.items() if count]
        record(rule_by_id("DQ-016"), rows)
        return depth

    gate = connectors_registered()
    report = restart_failed()
    gate >> [report, dead_letters()]
    verify(report)
