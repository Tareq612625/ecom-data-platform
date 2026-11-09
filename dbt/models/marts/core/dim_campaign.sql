{{ config(engine='MergeTree()', order_by='campaign_id') }}
select * from {{ ref('stg_campaigns') }}
