-- models/marts/dim_products.sql
-- One row per product / sub-product, with a simplified product_group for dashboard filtering.

with products as (

    select distinct product_key, product, sub_product
    from {{ ref('stg_complaints') }}

)

select
    product_key,
    product,
    sub_product,
    case
        when product ilike 'credit reporting%'                                  then 'Credit Reporting'
        when product ilike 'debt collection%'
          or product ilike 'debt or credit management%'
          or product ilike 'credit repair%'                                     then 'Debt Collection & Management'
        when product ilike '%credit card%' or product ilike '%prepaid card%'    then 'Cards'
        when product ilike '%checking%' or product ilike '%savings%'
          or product ilike 'bank account%'                                      then 'Banking'
        when product ilike 'mortgage%'                                          then 'Mortgage'
        when product ilike '%loan%'                                             then 'Consumer Loans'
        when product ilike '%money transfer%' or product ilike '%virtual currency%' then 'Payments & Crypto'
        else 'Other'
    end                                         as product_group,
    product ilike 'credit reporting%'           as is_credit_reporting
from products
