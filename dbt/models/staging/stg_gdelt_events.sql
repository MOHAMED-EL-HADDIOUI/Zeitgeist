-- GDELT 2.0 events, bronze pass-through with light normalization.
-- Everything stays string-typed here; silver casts and dedupes.
{{ config(materialized="view") }}

select
    globaleventid,
    sqldate,
    year,
    actor1code,
    actor1name,
    actor1countrycode,
    actor1type1code,
    actor2code,
    actor2name,
    actor2countrycode,
    actor2type1code,
    isrootevent,
    eventcode,
    eventbasecode,
    eventrootcode,
    quadclass,
    goldsteinscale,
    nummentions,
    numsources,
    numarticles,
    avgtone,
    actiongeo_countrycode,
    actiongeo_lat,
    actiongeo_long,
    dateadded,
    sourceurl,
    batch_ts,
    ingested_at
from {{ source("bronze", "gdelt_events") }}
