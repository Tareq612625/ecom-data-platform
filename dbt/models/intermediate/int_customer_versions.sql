-- SCD2 history of customer attributes, rebuilt from every CDC change in bronze.
-- A new version starts only when a tracked attribute actually changes. The first version is
-- open to the past so orders placed before CDC was switched on still find a match.
with changes as (
    select
        customer_id,
        segment,
        phone_verified,
        fromUnixTimestamp64Milli(ifNull(__source_ts_ms, 0)) as changed_at,
        _kafka_offset
    from {{ source('bronze', 'customers_cdc') }}
    where ifNull(__deleted, 'false') = 'false'
),

ordered as (
    select
        *,
        row_number() over w as rn,
        lagInFrame(tuple(segment, phone_verified)) over w as prev_attrs
    from changes
    window w as (partition by customer_id order by changed_at, _kafka_offset
                 rows between unbounded preceding and current row)
),

versions as (
    select customer_id, segment, phone_verified, changed_at
    from ordered
    where rn = 1 or tuple(segment, phone_verified) != prev_attrs
)

select
    cityHash64(customer_id, changed_at) as customer_sk,
    customer_id,
    segment,
    phone_verified,
    if(row_number() over w = 1, {{ beginning_of_time() }}, changed_at) as valid_from,
    leadInFrame(changed_at, 1, {{ end_of_time() }}) over w as valid_to
from versions
window w as (partition by customer_id order by changed_at
             rows between unbounded preceding and unbounded following)
