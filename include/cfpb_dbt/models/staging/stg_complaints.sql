-- models/staging/stg_complaints.sql
-- Cleans raw CFPB complaints: casts types, standardises text, derives flags and surrogate keys,
-- and keeps one row per complaint_id.

with source as (

    select * from {{ source('cfpb_raw', 'raw_complaints') }}

),

cleaned as (

    select
        try_to_number(complaint_id)                                          as complaint_id,

        -- API timestamps are ISO-8601 UTC strings, e.g. 2026-11-22T23:59:55.000Z
        try_to_date(left(date_received, 10))                                 as date_received,
        try_to_timestamp_ntz(replace(left(date_received, 19), 'T', ' '))     as received_at_utc,
        try_to_date(left(date_sent_to_company, 10))                          as date_sent_to_company,

        coalesce(nullif(trim(product), ''), 'Unknown')                       as product,
        coalesce(nullif(trim(sub_product), ''), 'Unknown')                   as sub_product,
        coalesce(nullif(trim(issue), ''), 'Not specified')                   as issue,
        coalesce(nullif(trim(sub_issue), ''), 'Not specified')               as sub_issue,
        coalesce(nullif(trim(company), ''), 'Unknown')                       as company_name,
        upper(nullif(trim(state), ''))                                       as state,
        coalesce(nullif(trim(submitted_via), ''), 'Unknown')                 as submitted_via,

        nullif(trim(timely), '')                                             as timely,
        coalesce(trim(timely) = 'Yes', false)                                as is_timely,
        coalesce(tags ilike '%servicemember%', false)                        as is_servicemember,
        coalesce(tags ilike '%older american%', false)                       as is_older_american,

        _loaded_at

    from source

),

deduplicated as (

    select *
    from cleaned
    qualify row_number() over (partition by complaint_id order by _loaded_at desc) = 1

),

us_states as (

    select state_code from {{ ref('state_population') }}

)

select
    d.complaint_id,
    d.date_received,
    d.received_at_utc,
    d.date_sent_to_company,

    -- surrogate keys for the dimensions (defined once, here)
    md5(d.company_name)                                  as company_key,
    md5(d.product || '|' || d.sub_product)               as product_key,

    d.product,
    d.sub_product,
    d.issue,
    d.sub_issue,
    d.company_name,
    d.state,
    s.state_code is not null                             as is_us_state,
    d.submitted_via,
    d.timely,
    d.is_timely,
    d.is_servicemember,
    d.is_older_american,
    d._loaded_at

from deduplicated d
left join us_states s
    on d.state = s.state_code
