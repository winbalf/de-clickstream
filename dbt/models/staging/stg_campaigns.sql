select
    campaign_id,
    campaign_name,
    channel,
    start_date,
    budget_usd
from {{ source('raw', 'dim_campaigns') }}
