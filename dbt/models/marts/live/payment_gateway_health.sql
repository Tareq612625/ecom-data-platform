-- Payment attempts per gateway in 5-minute buckets over the last 24 hours.
select
    toStartOfInterval(attempted_at, interval 5 minute) as bucket,
    gateway,
    count() as attempts,
    countIf(result != 'success') as failures,
    failures / attempts as failure_rate,
    quantile(0.95)(gateway_latency_ms) as p95_latency_ms
from {{ ref('stg_payment_attempts') }}
where attempted_at >= now() - interval 1 day
group by bucket, gateway
