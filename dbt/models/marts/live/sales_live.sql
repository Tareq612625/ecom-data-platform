-- Orders and GMV per minute over the last 3 days (Executive Live dashboard).
select
    toStartOfMinute(placed_at) as minute,
    channel,
    payment_method,
    count() as orders,
    sum(total_amount) as gmv
from {{ ref('stg_orders') }}
where placed_at >= now() - interval 3 day
group by minute, channel, payment_method
