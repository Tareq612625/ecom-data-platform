select
    shipment_id, order_id, courier_id, warehouse_id, tracking_no, cod_amount,
    status as shipment_status, promised_at, shipped_at, delivered_at, created_at, updated_at
from {{ current('shipments') }}
where _is_deleted = 0
