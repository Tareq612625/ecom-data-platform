"""
### Publish finance numbers with write–audit–publish

1. **write** `finance_daily` into `gold_staging` (dbt target `wap`), with its dbt tests;
2. **audit** it with business checks — a failure stops here and yesterday's numbers stay;
3. **publish** by swapping it into `gold` atomically (`EXCHANGE TABLES`);
4. the staging copy is dropped by a **teardown** task, which runs whatever happened.

A Deadline Alert fires if the run hasn't finished 2 hours after it was queued (finance expects
the numbers by 04:00 Dhaka).
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, AsyncCallback, DeadlineAlert, DeadlineReference, task
from cosmos.operators.local import DbtBuildLocalOperator

from ecom.assets import GOLD_FINANCE
from ecom.dbt import cosmos_configs, dbt_executable, project_dir
from ecom.defaults import START, default_args

_, wap_profile, _ = cosmos_configs("wap")

AUDITS = {
    "has rows for yesterday": (
        "SELECT count() > 0 FROM gold_staging.finance_daily "
        "WHERE date_key = toYYYYMMDD(toTimeZone(now(), 'Asia/Dhaka') - INTERVAL 1 DAY)"
    ),
    "no negative sales": "SELECT countIf(net_sales < 0 OR gross_sales < 0) = 0 FROM gold_staging.finance_daily",
    "completed revenue never above net sales": (
        "SELECT countIf(completed_revenue > net_sales + 0.01) = 0 FROM gold_staging.finance_daily"
    ),
    "net sales match the order-line fact": (
        "SELECT abs((SELECT sum(net_sales) FROM gold_staging.finance_daily) "
        "         - (SELECT sum(net_amount) FROM gold.fact_order_line)) < 1"
    ),
}

with DAG(
    dag_id="dbt_build_finance_wap",
    schedule="0 2 * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=1, execution_timeout=timedelta(minutes=30)),
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=2),
        callback=AsyncCallback("ecom.callbacks.deadline_missed", kwargs={"what": "finance_daily publication"}),
    ),
    tags=["transform", "finance", "wap", "tier1"],
    doc_md=__doc__,
) as dag:

    @task
    def clear_staging() -> None:
        from ecom.hooks.clickhouse import ClickHouseHook

        ClickHouseHook().command("DROP TABLE IF EXISTS gold_staging.finance_daily")

    write = DbtBuildLocalOperator(
        task_id="write_to_staging",
        project_dir=project_dir(),
        profile_config=wap_profile,
        dbt_executable_path=dbt_executable(),
        select=["finance_daily"],
        install_deps=False,
        pool="clickhouse_heavy",
    )

    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def audit() -> bool:
        from ecom.hooks.clickhouse import ClickHouseHook

        ch = ClickHouseHook()
        failed = [name for name, sql in AUDITS.items() if not ch.rows(sql)[0][0]]
        if failed:
            from ecom.callbacks import _send

            _send(f"finance_daily NOT published, audit failed: {', '.join(failed)}")
        return not failed

    @task(outlets=[GOLD_FINANCE])
    def publish() -> str:
        from ecom.hooks.clickhouse import ClickHouseHook

        ch = ClickHouseHook()
        exists = ch.rows("SELECT count() FROM system.tables WHERE database = 'gold' AND name = 'finance_daily'")[0][0]
        if exists:
            ch.command("EXCHANGE TABLES gold_staging.finance_daily AND gold.finance_daily")
        else:
            ch.command("RENAME TABLE gold_staging.finance_daily TO gold.finance_daily")
        return "published"

    @task
    def drop_staging() -> None:
        from ecom.hooks.clickhouse import ClickHouseHook

        ClickHouseHook().command("DROP TABLE IF EXISTS gold_staging.finance_daily")

    setup = clear_staging()
    setup >> write >> audit() >> publish() >> drop_staging().as_teardown(setups=setup)
