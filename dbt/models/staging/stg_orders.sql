select
    order_id, order_number, customer_id, shipping_address_id, campaign_id, channel,
    status as order_status, payment_method, subtotal, discount_total, shipping_fee, total_amount,
    placed_at, updated_at, _source_ts
from {{ current('orders') }}
where _is_deleted = 0
