select
    session_id,
    user_id,
    session_start,
    session_end,
    page_views,
    is_bounce,
    cast(session_start as date) as session_date,
    extract(epoch from (session_end - session_start)) as session_duration_sec
from {{ source('raw', 'silver_sessions') }}
