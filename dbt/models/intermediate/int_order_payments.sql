-- One row per order: what was captured, refunded and tried.
with payments as (
    select
        order_id,
        count() as payment_rows,
        countIf(captured_at is not null) as captures,
        sumIf(amount, captured_at is not null) as captured_amount,
        argMin(payment_status, payment_id) as payment_status,
        argMin(method, payment_id) as method
    from {{ ref('stg_payments') }}
    group by order_id
),

refunds as (
    select p.order_id as order_id, sum(r.amount) as refunded_amount, count() as refunds
    from {{ ref('stg_refunds') }} as r
    inner join {{ ref('stg_payments') }} as p on p.payment_id = r.payment_id
    where r.refund_status = 'completed'
    group by p.order_id
),

attempts as (
    select p.order_id as order_id, count() as attempts, countIf(a.result != 'success') as failed_attempts
    from {{ ref('stg_payment_attempts') }} as a
    inner join {{ ref('stg_payments') }} as p on p.payment_id = a.payment_id
    group by p.order_id
)

select
    p.order_id as order_id,
    p.method as method,
    p.payment_status as payment_status,
    p.payment_rows as payment_rows,
    p.captures as captures,
    p.captured_amount as captured_amount,
    ifNull(r.refunded_amount, 0) as refunded_amount,
    ifNull(r.refunds, 0) as refunds,
    ifNull(a.attempts, 0) as attempts,
    ifNull(a.failed_attempts, 0) as failed_attempts
from payments as p
left join refunds as r on r.order_id = p.order_id
left join attempts as a on a.order_id = p.order_id
