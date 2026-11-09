-- Conversion funnel per hour and channel: sessions -> product views -> carts -> checkouts -> orders.
with sessions as (
    select
        toStartOfHour(event_time) as hour,
        channel,
        uniqExact(session_id) as sessions,
        uniqExactIf(session_id, event_type = 'product_view') as viewing_sessions,
        uniqExactIf(session_id, event_type = 'add_to_cart') as cart_sessions,
        uniqExactIf(session_id, event_type = 'checkout_start') as checkout_sessions
    from {{ ref('stg_web_events') }}
    where event_time >= now() - interval 7 day
    group by hour, channel
),

orders as (
    select toStartOfHour(placed_at) as hour, channel, count() as orders
    from {{ ref('stg_orders') }}
    where placed_at >= now() - interval 7 day
    group by hour, channel
)

select
    s.hour as hour,
    s.channel as channel,
    s.sessions as sessions,
    s.viewing_sessions as viewing_sessions,
    s.cart_sessions as cart_sessions,
    s.checkout_sessions as checkout_sessions,
    o.orders as orders,
    if(s.sessions = 0, 0, o.orders / s.sessions) as conversion_rate
from sessions as s
left join orders as o on o.hour = s.hour and o.channel = s.channel
