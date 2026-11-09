{{ config(engine='MergeTree()', order_by='(customer_id, valid_from)') }}
-- SCD2: one row per version of a customer (segment, phone verification).
select
    v.customer_sk as customer_sk,
    v.customer_id as customer_id,
    v.segment as segment,
    v.phone_verified as phone_verified,
    c.signup_at as signup_at,
    c.email_hash as email_hash,
    v.valid_from as valid_from,
    v.valid_to as valid_to,
    v.valid_to = {{ end_of_time() }} as is_current
from {{ ref('int_customer_versions') }} as v
left join {{ ref('stg_customers') }} as c on c.customer_id = v.customer_id
