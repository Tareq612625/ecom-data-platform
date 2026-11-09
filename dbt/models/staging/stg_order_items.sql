select
    order_item_id, order_id, sku_id, seller_id, fulfilment_warehouse_id as warehouse_id,
    quantity, unit_price, discount, line_total, created_at
from {{ current('order_items') }}
where _is_deleted = 0
