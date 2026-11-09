-- Days of stock left per SKU and warehouse. Demand: the ML forecast when it exists (scaled from
-- category to SKU by the SKU's share of recent sales), otherwise the last 7 days' average.
with recent as (
    select product_key as sku_id, warehouse_id, sum(quantity) / 7 as units_per_day
    from {{ ref('fact_order_line') }}
    where placed_at >= now() - interval 7 day and order_status != 'cancelled'
    group by sku_id, warehouse_id
),

forecast as (
    select top_category, sum(yhat) / 7 as forecast_per_day
    from {{ source('ml', 'forecast_daily') }} final
    where run_date = (select max(run_date) from {{ source('ml', 'forecast_daily') }})
      and forecast_date between today() and today() + 6
    group by top_category
),

category_recent as (
    select p.top_category as top_category, sum(r.units_per_day) as category_units_per_day
    from recent as r
    inner join {{ ref('dim_product') }} as p on p.sku_id = r.sku_id
    group by top_category
),

demand as (
    select
        r.sku_id as sku_id,
        r.warehouse_id as warehouse_id,
        r.units_per_day as trailing_units_per_day,
        if(f.forecast_per_day > 0 and cr.category_units_per_day > 0,
           f.forecast_per_day * r.units_per_day / cr.category_units_per_day,
           r.units_per_day) as demand_per_day
    from recent as r
    inner join {{ ref('dim_product') }} as p on p.sku_id = r.sku_id
    left join forecast as f on f.top_category = p.top_category
    left join category_recent as cr on cr.top_category = p.top_category
)

select
    i.sku_id as sku_id,
    i.warehouse_id as warehouse_id,
    i.available as available,
    d.demand_per_day as demand_per_day,
    if(d.demand_per_day > 0, i.available / d.demand_per_day, 999) as days_of_cover,
    toInt32(greatest(0, ceil(d.demand_per_day * 14 - i.available))) as recommended_qty,
    days_of_cover < 3 as at_risk
from {{ ref('stg_inventory') }} as i
inner join demand as d on d.sku_id = i.sku_id and d.warehouse_id = i.warehouse_id
