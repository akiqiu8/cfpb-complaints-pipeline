-- A complaint cannot be forwarded to the company before CFPB received it.
-- Returns offending rows; the test passes when no rows are returned.
select complaint_id, date_received, date_sent_to_company, days_to_company
from {{ ref('fct_complaints') }}
where days_to_company < 0
