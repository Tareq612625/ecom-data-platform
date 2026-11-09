select sku_id, warehouse_id, on_hand, reserved, on_hand - reserved as available, updated_at
from {{ current('inventory') }}
where _is_deleted = 0
