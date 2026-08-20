-- Aggregate sanity: event counts must be positive (group-by with count(*) >= 1
-- by construction; this catches a future join regression that could zero them).
select event_date, source_domain, event_count
from {{ ref("gold_daily_source_volume") }}
where event_count <= 0
