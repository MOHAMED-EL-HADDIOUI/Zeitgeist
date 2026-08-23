# ADR 0002: Social-data governance (PII, retention, bias)

Status: accepted
Scope: any data about identifiable people entering the lake (today: Reddit
author handles; soon: Bluesky handles; RSS/GDELT editorial bylines excluded -
public professional attribution).

## Decisions

1. **Pseudonymize author handles at ingest, not downstream.** `reddit.py`
   stores `sha256(handle)[:16]` by default (`sources.reddit.pseudonymize_authors`,
   default true). Rationale: the narrative-lag product aggregates volume and
   timing; per-handle identity is never needed in gold. Hashing at the door
   means a future bronze leak cannot relink to identities, and no downstream
   consumer can opt into raw handles by accident.
   - The salt-less hash is *linkable across our own runs* (dedupe/analytics)
     but not reversible; rainbow-table attacks on weak handles are out of
     scope because we never expose the hashes externally.
   - Disabling the flag writes raw handles - permitted only for throwaway
     local debugging; never land raw-handle bronze into shared storage.

2. **Post text is retained as landed.** Titles/selftext/summaries are the
   analytical corpus; truncating them would break matching (ADR-0001).
   Compensating control: the lake is private-by-default (S3 public access
   blocked, SSE enabled) and never leaves the account.

3. **Retention tiers** (enforced where cheap today, Glue/iceberg later):
   - Bronze: lifecycle-tiered to STANDARD_IA at 90 days
     (`terraform/core`); raw reprocessing source of truth.
   - Silver/gold: indefinite - aggregated/pseudonymous by construction.
   - Checkpoints: operational state only (bounded rings), safe to reset.

4. **No enrichment that increases identifiability.** No follower graphs, no
   geolocation inference, no cross-source handle resolution. If a feature
   needs any of these, this ADR must be revised first.

5. **Bias handling.** Source-mix skews (GDELT wire/English bias, Reddit/Bluesky
   demographic skew) are documented in ADR-0001 and must be surfaced wherever
   lag or volume numbers are displayed - the dashboard carries a standing
   caption for this once social sources go live.

6. **LLM cost/token policy (forward-looking).** Any future LLM feature must
   route counters through the existing `observability.Metrics` seam so cost is
   attributable per run; batch summarization only, never per-item hot-path.
