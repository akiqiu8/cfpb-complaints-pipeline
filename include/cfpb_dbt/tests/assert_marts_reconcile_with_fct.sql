-- Every mart must account for every complaint in the fact table (no rows lost in joins).
-- mart_state_monthly only covers the 50 states + DC.
-- Returns a row (= test failure) when any total does not match.
with fct as (
    select count(*) as total, count_if(is_us_state) as total_us
    from {{ ref('fct_complaints') }}
),

marts as (
    select
        (select sum(complaints) from {{ ref('mart_company_performance') }}) as company_total,
        (select sum(complaints) from {{ ref('mart_issue_monthly') }})       as issue_total,
        (select sum(complaints) from {{ ref('mart_daily_volume') }})        as daily_total,
        (select sum(complaints) from {{ ref('mart_state_monthly') }})       as state_total
)

select *
from fct cross join marts
where company_total != total
   or issue_total   != total
   or daily_total   != total
   or state_total   != total_us
