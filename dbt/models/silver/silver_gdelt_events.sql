-- GDELT events, silver: cross-batch dedupe + explicit casts.
--
-- GDELT re-emits the same GlobalEventID in successive 15-min windows whenever a
-- new mention arrives (nummentions/numarticles grow). The ingestion checkpoint
-- cannot prevent this - it is the API contract - so the latest batch per event
-- wins: row_number() over (partition by globaleventid order by batch_ts desc).
--
-- All timestamps UTC-naive; empty numeric strings NULLified before casting.
{{ config(materialized="table") }}

with batched as (

    select
        *,
        row_number() over (
            partition by globaleventid
            order by batch_ts desc, ingested_at desc
        ) as rn
    from {{ ref("stg_gdelt_events") }}

)

select
    cast(globaleventid as bigint) as event_id,
    -- when the event happened (SQLDATE); falls back to the batch date only
    -- when GDELT omits it, so backfilled days keep their true event dates
    coalesce({{ parse_sql_date("sqldate") }}, cast(batch_ts as date)) as event_date,
    {{ parse_batch_ts("dateadded") }} as event_ingested_utc,
    cast(nullif(nummentions, '') as integer) as num_mentions,
    cast(nullif(numsources, '') as integer) as num_sources,
    cast(nullif(numarticles, '') as integer) as num_articles,
    cast(nullif(avgtone, '') as double) as avg_tone,
    cast(nullif(goldsteinscale, '') as double) as goldstein_scale,
    cast(nullif(quadclass, '') as integer) as quadclass,
    eventrootcode as event_root_code,
    actor1code as actor1_code,
    actor1name as actor1_name,
    actor1countrycode as actor1_country_code,
    actor2code as actor2_code,
    actor2name as actor2_name,
    actor2countrycode as actor2_country_code,
    actiongeo_countrycode as action_country_code,
    lower(sourceurl) as source_url,
    {{ regexp_extract_first("lower(sourceurl)", '://(?:www\\.)?([^/?#]+)') }} as source_domain,
    batch_ts,
    ingested_at
from batched
where rn = 1
