-- SKUs whose demand jumped in the last 2 hours (trending-detector stream app).
select
    t.sku_id as sku_id,
    p.title as title,
    p.top_category as top_category,
    max(t.ratio) as peak_ratio,
    max(t.score) as peak_score,
    max(t.window_start) as last_window
from {{ source('bronze', 'trending_products') }} as t
left join {{ ref('dim_product') }} as p on p.sku_id = t.sku_id
where t.window_start >= now() - interval 2 hour
group by sku_id, title, top_category
