{{ config(engine='MergeTree()', order_by='shipment_id') }}
-- Grain: one parcel. remittance_status comes from the daily COD remittance match.
with remittance as (
    select tracking_no, argMax(outcome, checked_at) as outcome
    from {{ source('dq', 'remittance_match') }} final
    group by tracking_no
)

select
    d.shipment_id as shipment_id,
    d.order_id as order_id,
    {{ dhaka_date_key('o.placed_at') }} as date_key,
    d.courier_id as courier_key,
    d.warehouse_id as warehouse_id,
    a.division as division,
    d.tracking_no as tracking_no,
    d.cod_amount as cod_amount,
    d.shipment_status as shipment_status,
    o.placed_at as placed_at,
    d.promised_at as promised_at,
    d.shipped_at as shipped_at,
    d.delivered_at as delivered_at,
    dateDiff('minute', o.placed_at, d.delivered_at) as delivery_minutes,
    d.sla_breached as sla_breached,
    d.is_rto as is_rto,
    d.failed_attempts as failed_attempts,
    multiIf(d.cod_amount = 0, 'prepaid', m.outcome = '', 'unchecked', m.outcome) as remittance_status
from {{ ref('int_order_delivery') }} as d
inner join {{ ref('stg_orders') }} as o on o.order_id = d.order_id
asof left join {{ ref('int_address_versions') }} as a
    on a.address_id = o.shipping_address_id and o.placed_at >= a.valid_from
left join remittance as m on m.tracking_no = d.tracking_no
