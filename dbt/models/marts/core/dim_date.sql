{{ config(engine='MergeTree()', order_by='date_key') }}
-- Calendar 2024-2027. Bangladesh weekend: Friday and Saturday.
select
    toYYYYMMDD(d) as date_key,
    d as date,
    toYear(d) as year,
    toQuarter(d) as quarter,
    toMonth(d) as month,
    monthName(d) as month_name,
    toISOWeek(d) as iso_week,
    toDayOfWeek(d) as day_of_week,
    dateName('weekday', d) as day_name,
    toDayOfWeek(d) in (5, 6) as is_weekend,
    toDayOfWeek(d) not in (5, 6) as is_banking_day
from (select toDate('2024-01-01') + number as d from numbers(1461))
