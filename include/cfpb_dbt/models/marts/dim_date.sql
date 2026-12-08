-- models/marts/dim_date.sql
-- Continuous calendar from the first complaint date to today.

with bounds as (

    select min(date_received) as start_date
    from {{ ref('stg_complaints') }}

),

spine as (

    select dateadd(day, row_number() over (order by seq4()) - 1, b.start_date) as date_day
    from bounds b,
         table(generator(rowcount => 3660))

)

select
    date_day,
    year(date_day)                          as year,
    quarter(date_day)                       as quarter,
    month(date_day)                         as month,
    date_trunc('month', date_day)           as month_start,
    monthname(date_day)                     as month_name,
    date_trunc('week', date_day)            as week_start,
    dayofweekiso(date_day)                  as day_of_week_iso,   -- 1 = Monday ... 7 = Sunday
    dayname(date_day)                       as day_name,
    dayofweekiso(date_day) in (6, 7)        as is_weekend
from spine
where date_day <= current_date()
