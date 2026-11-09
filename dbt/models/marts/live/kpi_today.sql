-- Today (Dhaka time) vs the same weekday last week, up to the same time of day.
with bounds as (
    select
        toStartOfDay(toTimeZone(now(), '{{ var("business_tz") }}')) as today_start,
        now() as right_now
),

orders as (
    select placed_at, total_amount, order_status
    from {{ ref('stg_orders') }}
    where placed_at >= now() - interval 8 day
)

select
    countIf(o.placed_at >= b.today_start) as orders_today,
    sumIf(o.total_amount, o.placed_at >= b.today_start) as gmv_today,
    if(orders_today = 0, 0, gmv_today / orders_today) as aov_today,
    countIf(o.placed_at >= b.today_start - interval 7 day and o.placed_at < b.right_now - interval 7 day)
        as orders_same_time_last_week,
    sumIf(o.total_amount, o.placed_at >= b.today_start - interval 7 day and o.placed_at < b.right_now - interval 7 day)
        as gmv_same_time_last_week,
    countIf(o.placed_at >= b.today_start and o.order_status = 'cancelled') as cancelled_today,
    now() as as_of
from orders as o
cross join bounds as b
