select review_id, order_item_id, customer_id, product_id, rating, body, status as review_status, created_at
from {{ current('reviews') }}
where _is_deleted = 0
