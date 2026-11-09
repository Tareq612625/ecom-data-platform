{{ config(engine='MergeTree()', order_by='return_item_id') }}
select
    ri.return_item_id as return_item_id,
    r.return_id as return_id,
    r.order_id as order_id,
    {{ dhaka_date_key('r.requested_at') }} as date_key,
    i.sku_id as product_key,
    i.seller_id as seller_key,
    r.reason_code as reason_code,
    r.return_status as return_status,
    ri.item_condition as item_condition,
    ri.quantity as quantity,
    i.line_total * ri.quantity / i.quantity as return_value,
    r.requested_at as requested_at,
    r.received_at as received_at
from {{ ref('stg_return_items') }} as ri
inner join {{ ref('stg_returns') }} as r on r.return_id = ri.return_id
inner join {{ ref('stg_order_items') }} as i on i.order_item_id = ri.order_item_id
