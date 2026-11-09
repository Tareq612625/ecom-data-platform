select
    event_id, event_type, event_time, session_id, anonymous_id, customer_id, sku_id, product_id,
    price, search_query, channel, device, utm_source, division
from {{ source('bronze', 'web_events') }} final
