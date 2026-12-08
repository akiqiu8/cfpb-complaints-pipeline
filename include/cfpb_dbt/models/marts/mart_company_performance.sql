-- models/marts/mart_company_performance.sql
-- Monthly complaint counts per company and product.
-- Only additive counts are stored; rates (e.g. timely response rate) must be computed AFTER
-- filtering/aggregating in the dashboard:  sum(complete_timely_complaints) / sum(complete_complaints)

{% set cutoff = "dateadd(day, -" ~ var('complete_period_days') ~ ", current_date())" %}

select
    d.month_start,
    c.company_key,
    c.company_name,
    c.is_credit_bureau,
    p.product,
    p.product_group,
    p.is_credit_reporting,
    count(*)                                                        as complaints,
    count_if(f.is_timely)                                           as timely_complaints,
    count_if(f.date_received < {{ cutoff }})                        as complete_complaints,
    count_if(f.date_received < {{ cutoff }} and f.is_timely)        as complete_timely_complaints
from {{ ref('fct_complaints') }} f
join {{ ref('dim_companies') }} c on f.company_key = c.company_key
join {{ ref('dim_products') }}  p on f.product_key = p.product_key
join {{ ref('dim_date') }}      d on f.date_received = d.date_day
group by all
