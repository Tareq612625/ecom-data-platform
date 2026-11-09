-- Returns per week, category, seller and reason, with the seller's return rate.
with returns as (
    select
        toMonday(toDate(toTimeZone(r.requested_at, '{{ var("business_tz") }}'))) as week,
        p.top_category as top_category,
        r.seller_key as seller_id,
        r.reason_code as reason_code,
        count() as return_lines,
        sum(r.return_value) as return_value
    from {{ ref('fact_return_line') }} as r
    left join {{ ref('dim_product') }} as p on p.sku_id = r.product_key
    group by week, top_category, seller_id, reason_code
),

sold as (
    select toMonday(toDate(toTimeZone(placed_at, '{{ var("business_tz") }}'))) as week, seller_key as seller_id,
           count() as lines_sold
    from {{ ref('fact_order_line') }}
    group by week, seller_id
)

select
    r.week as week,
    r.top_category as top_category,
    r.seller_id as seller_id,
    sl.seller_name as seller_name,
    r.reason_code as reason_code,
    r.return_lines as return_lines,
    r.return_value as return_value,
    s.lines_sold as lines_sold,
    if(s.lines_sold = 0, 0, r.return_lines / s.lines_sold) as return_rate
from returns as r
left join sold as s on s.week = r.week and s.seller_id = r.seller_id
left join {{ ref('dim_seller') }} as sl on sl.seller_id = r.seller_id
