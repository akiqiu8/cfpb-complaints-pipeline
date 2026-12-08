-- models/marts/fct_complaints.sql
-- One row per complaint, linked to dim_companies, dim_products and dim_date.
-- Incremental: each run only merges rows whose _loaded_at is newer than what is already here
-- (new complaints + complaints re-pulled in the 30-day lookback).
-- Time-relative flags (e.g. "complete period") are NOT stored here because they would go stale;
-- they are computed in the marts, which are rebuilt every run.

{{ config(
    materialized='incremental',
    unique_key='complaint_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
) }}

select
    complaint_id,
    company_key,
    product_key,
    date_received,                                                   -- FK -> dim_date.date_day
    received_at_utc,
    date_sent_to_company,
    datediff(day, date_received, date_sent_to_company)  as days_to_company,
    issue,
    sub_issue,
    state,
    is_us_state,
    submitted_via,
    is_timely,
    is_servicemember,
    is_older_american,
    _loaded_at
from {{ ref('stg_complaints') }}

{% if is_incremental() %}
where _loaded_at > (select coalesce(max(_loaded_at), '1900-01-01'::timestamp_ntz) from {{ this }})
{% endif %}
