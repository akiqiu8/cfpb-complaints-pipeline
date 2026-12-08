-- models/marts/dim_companies.sql
-- One row per financial institution.

select
    company_key,
    company_name,
    company_name in (
        'TRANSUNION INTERMEDIATE HOLDINGS, INC.',
        'EQUIFAX, INC.',
        'Experian Information Solutions Inc.'
    )                                   as is_credit_bureau,
    min(date_received)                  as first_complaint_date,
    max(date_received)                  as last_complaint_date,
    count(*)                            as total_complaints
from {{ ref('stg_complaints') }}
group by company_key, company_name
