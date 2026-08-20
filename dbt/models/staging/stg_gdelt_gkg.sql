-- GDELT GKG raw pass-through: landed as 27 opaque top-level columns; only the
-- record id (gkg_col01) and document id (gkg_col02) get names here. Parsing of
-- themes/tone is deferred to Phase 3 (narrative lag) by design.
{{ config(materialized="view") }}

select
    gkg_col01 as gkg_record_id,
    gkg_col02 as document_id,
    batch_ts,
    ingested_at
from {{ source("bronze", "gdelt_gkg") }}
