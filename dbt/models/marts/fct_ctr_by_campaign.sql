with clicks as (
    select
        campaign_id,
        event_date,
        count(*) as click_count,
        count(distinct user_id) as unique_users
    from {{ ref('stg_clicks') }}
    group by 1, 2
),

campaigns as (
    select * from {{ ref('dim_campaign') }}
)

select
    c.campaign_id,
    cam.campaign_name,
    cam.channel,
    c.event_date,
    c.click_count,
    c.unique_users,
    cam.budget_usd,
    case when cam.budget_usd > 0 then c.click_count::numeric / cam.budget_usd end as clicks_per_dollar
from clicks c
inner join campaigns cam on c.campaign_id = cam.campaign_id
