{{ config(engine='MergeTree()', order_by='sku_id') }}
select * from {{ ref('stg_products') }}
