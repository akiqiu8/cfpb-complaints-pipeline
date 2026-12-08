-- models/marts/mart_state_monthly.sql
-- Monthly complaint counts per US state (50 states + DC) and product group, with population
-- so the dashboard can show complaints per 100k residents.

select
    d.month_start,
    s.state_code,
    s.state_name,
    s.population,
    p.product_group,
    p.is_credit_reporting,
    count(*) as complaints
from {{ ref('fct_complaints') }} f
join {{ ref('state_population') }} s on f.state = s.state_code
join {{ ref('dim_products') }}     p on f.product_key = p.product_key
join {{ ref('dim_date') }}         d on f.date_received = d.date_day
group by all
