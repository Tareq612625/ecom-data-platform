"""
### Morning business report (08:00 Dhaka, must arrive by 09:00)

Yesterday's sales, payments, deliveries and open data-quality exceptions, sent to the
management channel (Telegram; logged when no bot is configured). A Deadline Alert fires if
the report hasn't gone out an hour after the run was queued.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, AsyncCallback, DeadlineAlert, DeadlineReference, task

from ecom.defaults import START, default_args

with DAG(
    dag_id="daily_business_report",
    schedule="0 8 * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=default_args(retries=2, execution_timeout=timedelta(minutes=10)),
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=AsyncCallback("ecom.callbacks.deadline_missed", kwargs={"what": "the daily business report"}),
    ),
    tags=["serve", "report"],
    doc_md=__doc__,
) as dag:

    @task
    def gather() -> dict:
        from ecom.hooks.clickhouse import ClickHouseHook

        ch = ClickHouseHook()
        sales = ch.rows("""
            SELECT uniqExact(order_id), sum(net_amount), sumIf(net_amount, is_completed),
                   uniqExactIf(order_id, payment_method = 'cod') / greatest(uniqExact(order_id), 1)
            FROM gold.fact_order_line
            WHERE date_key = toYYYYMMDD(toTimeZone(now(), 'Asia/Dhaka') - INTERVAL 1 DAY)""")[0]
        delivery = ch.rows("""
            SELECT countIf(shipment_status = 'delivered'), countIf(sla_breached), countIf(is_rto)
            FROM gold.fact_shipment
            WHERE toDate(toTimeZone(delivered_at, 'Asia/Dhaka')) = toDate(toTimeZone(now(), 'Asia/Dhaka')) - 1""")[0]
        dq = ch.rows("""
            SELECT countIf(severity = 'P1'), count(), sum(money_at_risk)
            FROM dq.exceptions FINAL WHERE status IN ('open', 'investigating', 'awaiting_approval')""")[0]
        return {
            "orders": int(sales[0]), "net_sales": float(sales[1] or 0), "completed_revenue": float(sales[2] or 0),
            "cod_share": float(sales[3] or 0), "delivered": int(delivery[0]), "late": int(delivery[1]),
            "rto": int(delivery[2]), "open_p1": int(dq[0]), "open_exceptions": int(dq[1]),
            "money_at_risk": float(dq[2] or 0),
        }

    @task
    def send(numbers: dict) -> str:
        from ecom.callbacks import _send

        text = (
            "📊 Yesterday\n"
            f"Orders {numbers['orders']:,} · net sales BDT {numbers['net_sales']:,.0f} · "
            f"completed BDT {numbers['completed_revenue']:,.0f} · COD {numbers['cod_share']:.0%}\n"
            f"Delivered {numbers['delivered']:,} · late {numbers['late']:,} · RTO {numbers['rto']:,}\n"
            f"Data quality: {numbers['open_p1']} open P1, {numbers['open_exceptions']} open in total, "
            f"BDT {numbers['money_at_risk']:,.0f} at risk"
        )
        _send(text)
        return text

    send(gather())
