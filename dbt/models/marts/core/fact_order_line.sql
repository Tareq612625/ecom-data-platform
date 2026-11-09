{{ config(engine='MergeTree()', order_by='(order_id, order_item_id)', partition_by='toYYYYMM(placed_at)') }}
-- Grain: one order line. Customer and ship-to division are taken as they were at order time
-- (ASOF joins on the SCD2 histories). dq_status comes from open data-quality exceptions.
with lines as (
    select
        i.order_item_id as order_item_id,
        i.order_id as order_id,
        o.order_number as order_number,
        o.customer_id as customer_id,
        o.shipping_address_id as shipping_address_id,
        i.sku_id as sku_id,
        i.seller_id as seller_id,
        i.warehouse_id as warehouse_id,
        o.campaign_id as campaign_id,
        o.channel as channel,
        o.payment_method as payment_method,
        o.order_status as order_status,
        o.placed_at as placed_at,
        i.quantity as quantity,
        i.unit_price as unit_price,
        i.discount as discount,
        i.line_total as line_total
    from {{ ref('stg_order_items') }} as i
    inner join {{ ref('stg_orders') }} as o on o.order_id = i.order_id
),

returned as (
    select order_item_id, sum(quantity) as returned_qty
    from {{ ref('stg_return_items') }}
    group by order_item_id
),

open_exceptions as (
    select
        toInt64(assumeNotNull(order_id)) as order_id,
        1 as flagged,
        max(rule_id in ('DQ-007', 'DQ-012')) as quarantined
    from {{ source('dq', 'exceptions') }} final
    where order_id is not null and status in ('open', 'investigating', 'awaiting_approval')
    group by order_id
)

select
    l.order_item_id as order_item_id,
    l.order_id as order_id,
    l.order_number as order_number,
    {{ dhaka_date_key('l.placed_at') }} as date_key,
    l.placed_at as placed_at,
    c.customer_sk as customer_sk,
    l.customer_id as customer_id,
    l.sku_id as product_key,
    l.seller_id as seller_key,
    l.warehouse_id as warehouse_id,
    a.division as division,
    a.district as district,
    l.campaign_id as campaign_key,
    l.channel as channel,
    l.payment_method as payment_method,
    l.order_status as order_status,
    p.payment_status as payment_status,
    d.shipment_status as delivery_status,
    d.courier_id as courier_key,
    l.quantity as quantity,
    l.unit_price as unit_price,
    l.quantity * l.unit_price as gross_amount,
    l.discount as discount_amount,
    l.line_total as net_amount,
    l.order_status = 'delivered' as is_completed,
    ifNull(r.returned_qty, 0) > 0 as is_returned,
    multiIf(x.quarantined = 1, 'quarantined', x.flagged = 1, 'flagged', 'ok') as dq_status
from lines as l
asof left join {{ ref('int_customer_versions') }} as c
    on c.customer_id = l.customer_id and l.placed_at >= c.valid_from
asof left join {{ ref('int_address_versions') }} as a
    on a.address_id = l.shipping_address_id and l.placed_at >= a.valid_from
left join {{ ref('int_order_payments') }} as p on p.order_id = l.order_id
left join {{ ref('int_order_delivery') }} as d on d.order_id = l.order_id
left join returned as r on r.order_item_id = l.order_item_id
left join open_exceptions as x on x.order_id = l.order_id
