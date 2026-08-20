-- RSS articles, silver: cross-feed link dedupe + UTC-naive typing.
--
-- Two feeds can report the same article URL (syndication), and a single feed
-- can list it twice in one payload; the ingester's link-hash checkpoint dedupes
-- across runs but not within/across feeds at once. Latest publication wins.
{{ config(materialized="table") }}

with ranked as (

    select
        *,
        row_number() over (
            partition by link
            order by published_utc desc, ingested_at desc
        ) as rn
    from {{ ref("stg_rss_articles") }}

)

select
    feed_name,
    link,
    title,
    summary,
    published_utc,
    author,
    {{ regexp_extract_first("lower(link)", '://(?:www\\.)?([^/?#]+)') }} as article_domain,
    ingested_at
from ranked
where rn = 1
