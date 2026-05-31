with source as (
    select * from {{ source('raw', 'bronze_clicks') }}
)

select
    event_id,
    user_id,
    session_id,
    campaign_id,
    page_url,
    event_type,
    event_ts,
    cast(event_ts as date) as event_date,
    referrer,
    user_agent
from source
