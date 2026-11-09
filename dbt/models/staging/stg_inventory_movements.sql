select movement_id, sku_id, warehouse_id, qty_delta, reason, ref_order_id, created_at
from {{ current('inventory_movements') }}
where _is_deleted = 0
