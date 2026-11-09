select courier_id, name as courier_name, service_level
from {{ current('couriers') }}
where _is_deleted = 0
