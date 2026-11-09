-- Weekly review summary per product: rating, negative share, most mentioned complaint.
with reviews as (
    select
        toMonday(toDate(toTimeZone(created_at, '{{ var("business_tz") }}'))) as week,
        product_id,
        rating,
        sentiment,
        language,
        arrayFilter(x -> x != '', splitByChar(',', ifNull(aspects, ''))) as aspect_list
    from {{ ref('fact_review') }}
)

select
    week,
    product_id,
    count() as reviews,
    avg(rating) as avg_rating,
    countIf(sentiment = 'negative') / count() as negative_share,
    topKArrayIf(3)(aspect_list, sentiment = 'negative') as top_complaints,
    countIf(language = 'bn') as bangla_reviews,
    countIf(language = 'banglish') as banglish_reviews
from reviews
group by week, product_id
