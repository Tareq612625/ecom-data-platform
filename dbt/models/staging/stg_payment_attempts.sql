select attempt_id, payment_id, gateway, result, error_code, gateway_latency_ms, attempted_at
from {{ current('payment_attempts') }}
where _is_deleted = 0
