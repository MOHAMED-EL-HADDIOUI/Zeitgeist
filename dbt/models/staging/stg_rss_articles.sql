-- RSS articles, bronze pass-through: feed-level noise already normalized by
-- the ingester (UTC, per-feed dedupe); silver does cross-feed link dedupe.
{{ config(materialized="view") }}

select
    feed_name,
    link,
    title,
    summary,
    published_utc,
    author,
    ingested_at
from {{ source("bronze", "rss_articles") }}
