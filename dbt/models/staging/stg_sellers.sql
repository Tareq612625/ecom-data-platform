select seller_id, name as seller_name, seller_type, division, joined_at, status as seller_status
from {{ current('sellers') }}
where _is_deleted = 0
