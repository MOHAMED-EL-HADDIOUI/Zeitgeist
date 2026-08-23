-- Gold: daily event volume by source domain + tone. Drives the dashboard's
-- "which outlets are moving the story" view. event_date is the real GDELT
-- event date (SQLDATE), not the ingest batch date.
{{ config(materialized="table") }}

select
    event_date,
    source_domain,
    count(*) as event_count,
    sum(num_articles) as total_articles,
    avg(avg_tone) as avg_tone
from {{ ref("silver_gdelt_events") }}
where source_domain is not null
group by 1, 2
