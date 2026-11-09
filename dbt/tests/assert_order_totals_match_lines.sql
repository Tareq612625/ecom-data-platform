-- Severity warn: the store injects DQ-008 on purpose; data-quality DAGs open exceptions for it.
-- dbt reports the count so a sudden jump is visible in every build.
{{ config(severity='warn') }}

select o.order_id, o.subtotal, sum(i.line_total) as lines_total
from {{ ref('stg_orders') }} as o
inner join {{ ref('stg_order_items') }} as i on i.order_id = o.order_id
group by o.order_id, o.subtotal
having abs(o.subtotal - lines_total) > 0.01
