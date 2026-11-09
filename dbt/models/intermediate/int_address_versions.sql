-- SCD2 history of where each address is (customers move; the division at order time matters).
with changes as (
    select
        address_id,
        customer_id,
        division,
        district,
        fromUnixTimestamp64Milli(ifNull(__source_ts_ms, 0)) as changed_at,
        _kafka_offset
    from {{ source('bronze', 'addresses_cdc') }}
    where ifNull(__deleted, 'false') = 'false'
),

ordered as (
    select
        *,
        row_number() over w as rn,
        lagInFrame(tuple(division, district)) over w as prev_attrs
    from changes
    window w as (partition by address_id order by changed_at, _kafka_offset
                 rows between unbounded preceding and current row)
),

versions as (
    select address_id, customer_id, division, district, changed_at
    from ordered
    where rn = 1 or tuple(division, district) != prev_attrs
)

select
    address_id,
    customer_id,
    division,
    district,
    if(row_number() over w = 1, {{ beginning_of_time() }}, changed_at) as valid_from,
    leadInFrame(changed_at, 1, {{ end_of_time() }}) over w as valid_to
from versions
window w as (partition by address_id order by changed_at
             rows between unbounded preceding and unbounded following)
