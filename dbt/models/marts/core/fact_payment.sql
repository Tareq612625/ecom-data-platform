{{ config(engine='MergeTree()', order_by='payment_id') }}
-- Grain: one payment. settlement_status comes from the daily three-way match (recon_payments_daily).
with attempts as (
    select payment_id, count() as attempts, countIf(result != 'success') as failed_attempts
    from {{ ref('stg_payment_attempts') }}
    group by payment_id
),

refunds as (
    select payment_id, sum(amount) as refunded_amount
    from {{ ref('stg_refunds') }}
    where refund_status = 'completed'
    group by payment_id
),

settlement as (
    select gateway_txn_id, argMax(outcome, checked_at) as outcome
    from {{ source('dq', 'settlement_match') }} final
    group by gateway_txn_id
)

select
    p.payment_id as payment_id,
    p.order_id as order_id,
    {{ dhaka_date_key('p.created_at') }} as date_key,
    p.method as method,
    p.provider as provider,
    p.gateway_txn_id as gateway_txn_id,
    p.amount as amount,
    p.payment_status as payment_status,
    p.captured_at as captured_at,
    ifNull(a.attempts, 0) as attempts,
    ifNull(a.failed_attempts, 0) as failed_attempts,
    ifNull(r.refunded_amount, 0) as refunded_amount,
    multiIf(p.method = 'cod', 'cash', s.outcome = '', 'unchecked', s.outcome) as settlement_status
from {{ ref('stg_payments') }} as p
left join attempts as a on a.payment_id = p.payment_id
left join refunds as r on r.payment_id = p.payment_id
left join settlement as s on s.gateway_txn_id = p.gateway_txn_id
