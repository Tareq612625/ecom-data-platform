select event_id, shipment_id, event_type, location, event_at
from {{ current('shipment_events') }}
where _is_deleted = 0
