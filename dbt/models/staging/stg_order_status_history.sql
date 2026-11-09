select history_id, order_id, from_status, to_status, actor, changed_at
from {{ current('order_status_history') }}
where _is_deleted = 0
