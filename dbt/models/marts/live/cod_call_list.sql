-- COD orders not yet shipped, ranked by refusal risk (rto-scorer): who operations should call.
select
    r.order_id as order_id,
    o.order_number as order_number,
    o.total_amount as order_total,
    o.order_status as order_status,
    r.risk_score as risk_score,
    r.top_reasons as top_reasons,
    r.model_version as model_version,
    r.scored_at as scored_at
from {{ source('bronze', 'order_risk') }} as r final
inner join {{ ref('stg_orders') }} as o on o.order_id = r.order_id
where o.payment_method = 'cod' and o.order_status in ('confirmed', 'packed')
order by r.risk_score desc
