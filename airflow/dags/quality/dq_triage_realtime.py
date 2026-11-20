"""
### Triage P1 integrity violations as they happen

Event-driven: an **AssetWatcher** listens to Kafka `dq.violations.v1` and starts a run for each
**P1** violation from the `integrity-monitor` stream app (for example a customer charged twice).
A person decides in Airflow (*Required actions*) — refund, false positive, or escalate — and the
decision is recorded on the exception and sent back to the store's `ops` schema.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.apache.kafka.triggers.await_message import AwaitMessageTrigger
from airflow.providers.standard.operators.hitl import HITLBranchOperator
from airflow.sdk import DAG, Asset, AssetWatcher, task

from ecom.defaults import START, default_args

# AwaitMessageTrigger directly, not KafkaMessageQueueTrigger: the common.messaging wrapper scans every
# installed provider on import (10 s per parse on this machine, every two minutes).
# poll_interval=0: the provider sleeps poll_interval after *every* non-matching message, so with the
# default 5 s a burst of P2/P3 violations delayed the next P1 by minutes. An idle topic still waits
# poll_timeout inside poll(), so this does not spin.
trigger = AwaitMessageTrigger(
    topics=["dq.violations.v1"],
    kafka_config_id="kafka_default",
    apply_function="ecom.dq.p1_violation",
    poll_timeout=1,
    poll_interval=0,
)
P1_VIOLATIONS = Asset("kafka.dq_violations_p1", watchers=[AssetWatcher(name="dq_p1_violations", trigger=trigger)])

OPTIONS = {
    "Refund the extra charge": "refund_duplicate",
    "Not a problem (false positive)": "mark_false_positive",
    "Escalate to the finance lead": "escalate",
}

with DAG(
    dag_id="dq_triage_realtime",
    schedule=[P1_VIOLATIONS],
    start_date=START,
    catchup=False,
    default_args=default_args(retries=1, execution_timeout=timedelta(minutes=5)),
    tags=["quality", "event-driven", "tier1"],
    doc_md=__doc__,
) as dag:

    @task
    def open_exception(triggering_asset_events=None) -> dict:
        """Find the violation in the triggering event and make sure its exception exists."""
        from ecom.dq import record, rule_by_id

        def find(obj):
            if isinstance(obj, dict):
                if "violation_id" in obj:
                    return obj
                for value in obj.values():
                    hit = find(value)
                    if hit:
                        return hit
            elif isinstance(obj, list):
                for value in obj:
                    hit = find(value)
                    if hit:
                        return hit
            return None

        events = [e for evs in (triggering_asset_events or {}).values() for e in evs]
        violation = next((v for v in (find(getattr(e, "extra", {})) for e in events) if v), None)
        if violation is None:
            raise ValueError(f"no violation payload in {events!r}")
        rule = rule_by_id(violation["rule_id"])
        record(rule, [{"ref": violation["ref"], "order_id": violation.get("order_id"),
                       "amount": violation.get("amount"), "detail": violation.get("detail", "")}])
        return {**violation, "exception_id": f"{violation['rule_id']}:{violation['ref']}"}

    found = open_exception()

    decide = HITLBranchOperator(
        task_id="decide",
        subject=(
            "{{ ti.xcom_pull('open_exception')['rule_id'] }} on order "
            "{{ ti.xcom_pull('open_exception')['order_id'] }}"
        ),
        body=(
            "**{{ ti.xcom_pull('open_exception')['detail'] }}**\n\n"
            "Amount at risk: BDT {{ ti.xcom_pull('open_exception')['amount'] }}\n\n"
            "Exception: `{{ ti.xcom_pull('open_exception')['exception_id'] }}`"
        ),
        options=list(OPTIONS),
        options_mapping=OPTIONS,
        response_timeout=timedelta(hours=4),
        execution_timeout=timedelta(hours=4, minutes=5),
    )

    @task
    def refund_duplicate(case: dict) -> None:
        """Ask the store to refund (reverse ETL into ops.dq_exceptions) and resolve the exception."""
        from ecom.dq import set_exception_status
        from ecom.reverse_etl import upsert_exception_action

        upsert_exception_action(case, action="refund_requested")
        set_exception_status(case["exception_id"], "resolved", "refund requested via Airflow approval")

    @task
    def mark_false_positive(case: dict) -> None:
        from ecom.dq import set_exception_status

        set_exception_status(case["exception_id"], "false_positive", "marked false positive via Airflow approval")

    @task
    def escalate(case: dict) -> None:
        from ecom.callbacks import _send
        from ecom.dq import set_exception_status

        set_exception_status(case["exception_id"], "investigating", "escalated to the finance lead")
        _send(f"Escalated {case['exception_id']}: {case.get('detail')} (BDT {case.get('amount')})")

    found >> decide >> [refund_duplicate(found), mark_false_positive(found), escalate(found)]
