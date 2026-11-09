select refund_id, payment_id, return_id, gateway_refund_id, amount, status as refund_status, refunded_at, created_at
from {{ current('refunds') }}
where _is_deleted = 0
