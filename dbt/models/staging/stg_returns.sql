select return_id, order_id, customer_id, reason_code, status as return_status, requested_at, received_at
from {{ current('returns') }}
where _is_deleted = 0
