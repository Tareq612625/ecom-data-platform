select
    payment_id, order_id, method, provider, gateway_txn_id, amount,
    status as payment_status, captured_at, created_at, updated_at
from {{ current('payments') }}
where _is_deleted = 0
