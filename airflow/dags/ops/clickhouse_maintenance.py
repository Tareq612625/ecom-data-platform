"""
### Nightly ClickHouse maintenance

* `OPTIMIZE … FINAL` on the current month of each silver table, so `FINAL` reads stay fast and
  deleted rows are physically removed;
* warns when a partition has too many parts (inserts batched too small).

Low priority and the `clickhouse_heavy` pool: it never competes with dbt or data-quality runs.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task

from ecom.defaults import START, default_args

with DAG(
    dag_id="clickhouse_maintenance",
    schedule="30 3 * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=1, execution_timeout=timedelta(minutes=30), priority_weight=1),
    tags=["ops", "clickhouse"],
    doc_md=__doc__,
) as dag:

    @task
    def silver_tables() -> list[str]:
        from ecom.hooks.clickhouse import ClickHouseHook

        return [r[0] for r in ClickHouseHook().rows(
            "SELECT name FROM system.tables WHERE database = 'silver' AND engine LIKE '%ReplacingMergeTree'")]

    @task(pool="clickhouse_heavy", map_index_template="{{ table_name }}")
    def optimize(table: str) -> str:
        from airflow.sdk import get_current_context

        from ecom.hooks.clickhouse import ClickHouseHook

        get_current_context()["table_name"] = table
        ch = ClickHouseHook()
        partitioned = ch.rows(
            "SELECT partition_key != '' FROM system.tables WHERE database = 'silver' AND name = {t:String}",
            {"t": table})[0][0]
        where = " PARTITION tuple(toYYYYMM(now()))" if partitioned else ""
        ch.command(f"OPTIMIZE TABLE silver.`{table}`{where} FINAL")
        return table

    @task
    def check_parts() -> list:
        from ecom.hooks.clickhouse import ClickHouseHook

        busy = ClickHouseHook().rows("""
            SELECT database, table, partition, count() AS parts
            FROM system.parts WHERE active AND database IN ('bronze', 'silver', 'gold')
            GROUP BY database, table, partition HAVING parts > 300""")
        if busy:
            from ecom.callbacks import _send

            _send(f"ClickHouse: partitions with > 300 parts (check sink batch size): {busy[:5]}")
        return busy

    optimize.expand(table=silver_tables()) >> check_parts()
