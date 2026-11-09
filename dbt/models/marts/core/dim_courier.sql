{{ config(engine='MergeTree()', order_by='courier_id') }}
select * from {{ ref('stg_couriers') }}
