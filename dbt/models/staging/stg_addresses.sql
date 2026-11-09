select address_id, customer_id, label, division, district, is_default
from {{ current('addresses') }}
where _is_deleted = 0
