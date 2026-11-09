-- one row per SKU with its product, brand and category path
select
    v.sku_id as sku_id,
    v.sku_code as sku_code,
    v.product_id as product_id,
    p.title as title,
    b.name as brand,
    c.name as category,
    if(top.name = '', c.name, top.name) as top_category,
    p.seller_id as seller_id,
    v.size as size,
    v.color as color,
    v.list_price as list_price,
    v.cost_price as cost_price,
    p.status as product_status
from {{ current('product_variants', 'v') }}
inner join {{ current('products', 'p') }} on p.product_id = v.product_id
left join {{ current('brands', 'b') }} on b.brand_id = p.brand_id
left join {{ current('categories', 'c') }} on c.category_id = p.category_id
left join {{ current('categories', 'top') }} on top.category_id = c.parent_id
where v._is_deleted = 0 and p._is_deleted = 0
