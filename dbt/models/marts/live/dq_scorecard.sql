-- Data-quality scorecard per rule and Dhaka day, with open exceptions and money at risk.
with runs as (
    select
        toDate(toTimeZone(checked_at, '{{ var("business_tz") }}')) as day,
        rule_id,
        any(rule_name) as rule_name,
        any(severity) as severity,
        count() as runs,
        countIf(passed) as passed_runs,
        max(violations) as max_violations
    from {{ source('dq', 'rule_results') }}
    group by day, rule_id
),

open_exceptions as (
    select rule_id, count() as open_exceptions, sum(money_at_risk) as money_at_risk
    from {{ source('dq', 'exceptions') }} final
    where status in ('open', 'investigating', 'awaiting_approval')
    group by rule_id
)

select
    r.day as day,
    r.rule_id as rule_id,
    r.rule_name as rule_name,
    r.severity as severity,
    r.runs as runs,
    r.passed_runs / r.runs as pass_rate,
    r.max_violations as max_violations,
    ifNull(e.open_exceptions, 0) as open_exceptions,
    ifNull(e.money_at_risk, 0) as money_at_risk
from runs as r
left join open_exceptions as e on e.rule_id = r.rule_id
