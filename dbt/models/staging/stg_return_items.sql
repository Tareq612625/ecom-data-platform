select return_item_id, return_id, order_item_id, quantity, item_condition
from {{ current('return_items') }}
where _is_deleted = 0
