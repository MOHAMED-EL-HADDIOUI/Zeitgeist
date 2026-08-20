-- Gold: top domains across both GDELT and RSS per day, so the dashboard can rank
-- outlets regardless of which stream surfaced them.
{{ config(materialized="table") }}

with gdelt_domains as (

    select
        cast(batch_ts as date) as event_date,
        source_domain as domain,
        count(*) as mentions,
        'gdelt' as source_kind
    from {{ ref("silver_gdelt_events") }}
    where source_domain is not null
    group by 1, 2

),

rss_domains as (

    select
        cast(published_utc as date) as event_date,
        article_domain as domain,
        count(*) as mentions,
        'rss' as source_kind
    from {{ ref("silver_rss_articles") }}
    where article_domain is not null
    group by 1, 2

),

combined as (

    select * from gdelt_domains
    union all
    select * from rss_domains

)

select
    event_date,
    domain,
    sum(case when source_kind = 'gdelt' then mentions else 0 end) as gdelt_mentions,
    sum(case when source_kind = 'rss' then mentions else 0 end) as rss_mentions,
    sum(mentions) as total_mentions
from combined
group by 1, 2
