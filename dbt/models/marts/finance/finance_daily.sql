{{ config(engine='MergeTree()', order_by='(date_key, payment_method)') }}
-- Finance view per Dhaka day and payment method. Published only through write-audit-publish
-- (Airflow dbt_build_finance_wap): built in gold_staging, audited, then EXCHANGEd into gold.
with sales as (
    select
        date_key,
        payment_method,
        uniqExact(order_id) as orders,
        sum(gross_amount) as gross_sales,
        sum(discount_amount) as discounts,
        sum(net_amount) as net_sales,
        sumIf(net_amount, is_completed) as completed_revenue,
        sumIf(net_amount, is_returned) as returned_value
    from {{ ref('fact_order_line') }}
    group by date_key, payment_method
),

payments as (
    select
        {{ dhaka_date_key('captured_at') }} as date_key,
        method as payment_method,
        sum(amount) as captured_amount,
        count() as captures
    from {{ ref('stg_payments') }}
    where captured_at is not null
    group by date_key, payment_method
),

refunds as (
    select
        {{ dhaka_date_key('r.refunded_at') }} as date_key,
        p.method as payment_method,
        sum(r.amount) as refunded_amount
    from {{ ref('stg_refunds') }} as r
    inner join {{ ref('stg_payments') }} as p on p.payment_id = r.payment_id
    where r.refund_status = 'completed' and r.refunded_at is not null
    group by date_key, payment_method
),

settled as (
    select
        toYYYYMMDD(toDate(toTimeZone(occurred_at, '{{ var("business_tz") }}'))) as date_key,
        gateway as payment_method,
        sumIf(amount, type = 'capture') as settled_amount,
        sum(fee) as gateway_fees
    from {{ source('ext', 'gateway_settlements') }} final
    group by date_key, payment_method
),

keys as (
    select date_key, payment_method from sales
    union distinct select date_key, payment_method from payments
    union distinct select date_key, payment_method from refunds
)

select
    -- the keys come partly from nullable timestamps (captured_at, refunded_at): ClickHouse won't
    -- sort a MergeTree by nullable columns, so make them non-nullable (they're never NULL here)
    ifNull(k.date_key, 0) as date_key,
    ifNull(k.payment_method, 'unknown') as payment_method,
    ifNull(s.orders, 0) as orders,
    ifNull(s.gross_sales, 0) as gross_sales,
    ifNull(s.discounts, 0) as discounts,
    ifNull(s.net_sales, 0) as net_sales,
    ifNull(s.completed_revenue, 0) as completed_revenue,
    ifNull(s.returned_value, 0) as returned_value,
    ifNull(p.captured_amount, 0) as captured_amount,
    ifNull(r.refunded_amount, 0) as refunded_amount,
    ifNull(st.settled_amount, 0) as settled_amount,
    ifNull(st.gateway_fees, 0) as gateway_fees,
    now() as built_at
from keys as k
left join sales as s on s.date_key = k.date_key and s.payment_method = k.payment_method
left join payments as p on p.date_key = k.date_key and p.payment_method = k.payment_method
left join refunds as r on r.date_key = k.date_key and r.payment_method = k.payment_method
left join settled as st on st.date_key = k.date_key and st.payment_method = k.payment_method
