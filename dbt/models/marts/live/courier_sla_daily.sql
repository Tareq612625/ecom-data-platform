-- Courier scorecard per Dhaka day and division.
select
    toDate(toTimeZone(s.placed_at, '{{ var("business_tz") }}')) as day,
    c.courier_name as courier,
    s.division as division,
    count() as parcels,
    countIf(s.shipment_status = 'delivered') as delivered,
    countIf(s.sla_breached) as late,
    countIf(s.is_rto) as rto,
    sum(s.failed_attempts) as failed_attempts,
    if(delivered = 0, 0, late / delivered) as late_rate,
    if(parcels = 0, 0, rto / parcels) as rto_rate,
    avgIf(s.delivery_minutes, s.delivered_at is not null) / 60 as avg_delivery_hours
from {{ ref('fact_shipment') }} as s
left join {{ ref('dim_courier') }} as c on c.courier_id = s.courier_key
group by day, courier, division
