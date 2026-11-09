{{ config(engine='MergeTree()', order_by='customer_id') }}
-- Recency / frequency / monetary scores (1 = worst, 5 = best) and a churn flag:
-- no order for more than twice the customer's usual gap between orders.
with orders as (
    select customer_id, order_id, any(placed_at) as placed_at, sumIf(net_amount, is_completed) as revenue
    from {{ ref('fact_order_line') }}
    group by customer_id, order_id
),

per_customer as (
    select
        customer_id,
        count() as orders,
        sum(revenue) as monetary,
        max(placed_at) as last_order_at,
        dateDiff('day', max(placed_at), now()) as recency_days,
        if(count() > 1, dateDiff('day', min(placed_at), max(placed_at)) / (count() - 1), null) as avg_gap_days
    from orders
    group by customer_id
),

scored as (
    select
        *,
        ntile(5) over (order by recency_days desc) as r_score,
        ntile(5) over (order by orders) as f_score,
        ntile(5) over (order by monetary) as m_score
    from per_customer
)

select
    customer_id,
    orders,
    monetary,
    last_order_at,
    recency_days,
    avg_gap_days,
    r_score,
    f_score,
    m_score,
    multiIf(
        r_score >= 4 and f_score >= 4, 'champion',
        r_score >= 3 and f_score >= 3, 'loyal',
        r_score <= 2 and f_score >= 3, 'at_risk',
        r_score <= 2, 'hibernating',
        'new_or_casual'
    ) as segment,
    avg_gap_days is not null and recency_days > 2 * avg_gap_days as churn_risk
from scored
