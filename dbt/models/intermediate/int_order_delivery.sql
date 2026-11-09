-- One row per shipped order: courier, promise, outcome.
with events as (
    select
        shipment_id,
        countIf(event_type = 'failed_attempt') as failed_attempts,
        minIf(event_at, event_type = 'out_for_delivery') as first_out_for_delivery_at
    from {{ ref('stg_shipment_events') }}
    group by shipment_id
)

select
    s.order_id as order_id,
    s.shipment_id as shipment_id,
    s.courier_id as courier_id,
    s.warehouse_id as warehouse_id,
    s.tracking_no as tracking_no,
    s.cod_amount as cod_amount,
    s.shipment_status as shipment_status,
    s.promised_at as promised_at,
    s.shipped_at as shipped_at,
    s.delivered_at as delivered_at,
    s.shipment_status in ('rto_initiated', 'rto_received') as is_rto,
    s.delivered_at is not null and s.delivered_at > s.promised_at as sla_breached,
    ifNull(e.failed_attempts, 0) as failed_attempts
from {{ ref('stg_shipments') }} as s
left join events as e on e.shipment_id = s.shipment_id
