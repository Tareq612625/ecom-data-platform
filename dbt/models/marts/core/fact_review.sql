{{ config(engine='MergeTree()', order_by='review_id') }}
-- Sentiment and aspects come from the review-enricher stream app; rating is the fallback.
with sentiment as (
    select
        review_id,
        argMax(language, enriched_at_ms) as language,
        argMax(sentiment, enriched_at_ms) as sentiment,
        argMax(sentiment_score, enriched_at_ms) as sentiment_score,
        argMax(aspects, enriched_at_ms) as aspects
    from {{ source('bronze', 'review_sentiment') }}
    group by review_id
)

select
    rv.review_id as review_id,
    rv.order_item_id as order_item_id,
    {{ dhaka_date_key('rv.created_at') }} as date_key,
    rv.product_id as product_id,
    i.sku_id as product_key,
    i.seller_id as seller_key,
    rv.customer_id as customer_id,
    rv.rating as rating,
    rv.review_status as review_status,
    if(s.language = '', 'unknown', s.language) as language,
    if(s.sentiment = '', multiIf(rv.rating >= 4, 'positive', rv.rating = 3, 'neutral', 'negative'), s.sentiment)
        as sentiment,
    s.sentiment_score as sentiment_score,
    s.aspects as aspects,
    rv.created_at as created_at
from {{ ref('stg_reviews') }} as rv
left join {{ ref('stg_order_items') }} as i on i.order_item_id = rv.order_item_id
left join sentiment as s on s.review_id = rv.review_id
