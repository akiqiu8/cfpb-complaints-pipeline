-- models/marts/mart_daily_volume.sql
-- Daily complaint counts per product group (day-of-week x month heatmap, seasonality).

select
    d.date_day,
    d.month_start,
    d.day_of_week_iso,
    d.day_name,
    d.is_weekend,
    p.product_group,
    p.is_credit_reporting,
    count(*) as complaints
from {{ ref('fct_complaints') }} f
join {{ ref('dim_products') }} p on f.product_key = p.product_key
join {{ ref('dim_date') }}     d on f.date_received = d.date_day
group by all
