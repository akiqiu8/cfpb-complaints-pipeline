-- models/marts/mart_issue_monthly.sql
-- Monthly complaint counts per product and issue (treemap / rising issues).

select
    d.month_start,
    p.product,
    p.product_group,
    p.is_credit_reporting,
    f.issue,
    count(*) as complaints
from {{ ref('fct_complaints') }} f
join {{ ref('dim_products') }} p on f.product_key = p.product_key
join {{ ref('dim_date') }}     d on f.date_received = d.date_day
group by all
