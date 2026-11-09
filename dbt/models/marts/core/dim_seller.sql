{{ config(engine='MergeTree()', order_by='seller_id') }}
select * from {{ ref('stg_sellers') }}
