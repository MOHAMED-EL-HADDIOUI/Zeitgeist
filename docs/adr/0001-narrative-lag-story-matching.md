# ADR 0001: Story matching for the narrative-lag score

Status: accepted (design; implementation is Phase 3)
Context: project.txt defines the narrative-lag score as the product's
differentiator. Nothing in silver/gold yet provides a "same story" join key
across GDELT, RSS, and (later) Reddit/Bluesky. This ADR fixes the approach so
Phase-2 schemas do not preclude it.

## Problem

Narrative lag needs, per topic/story: first-seen timestamps on each side
(news vs social), then `lag = t_social_first - t_news_first` (sign = who broke
it). The hard part is deciding that a GDELT event, an RSS article, and a
Bluesky post refer to the same story. There is no shared identifier.

## Decision

**Three-layer matching, cheapest layer that works first:**

1. **Lexical / entity key (Phase 3a).** Normalize each item into candidate
   keys: lowercased entity n-grams from RSS titles/summaries + GKG themes
   (parse `gkg_col15` V2ENAMES/V1THEMES blocks already landed raw in bronze)
   + actor codes (`actor1name`, `actor2name`). Match stories by weighted
   overlap of these keys within a sliding time window (6h default).
   Deterministic, debuggable, zero ML dependency.
2. **Embedding similarity (Phase 3b, optional).** Only if (1)'s precision is
   demonstrably too low on the eval set: embed titles/summaries with a small
   sentence-transformer, cluster within the same time window, require cluster
   overlap with (1) as confirmation. Cost-controlled: embeddings computed once
   at silver, not at query time.
3. **No LLM matching.** LLM calls are rejected for the hot path: cost scales
   with volume, latency breaks real-time claims, nondeterminism breaks
   reproducibility. LLM use stays reserved for human-facing summaries.

**Schema homes:**

- `silver_topics`: one row per (story_id, source_kind, item_id), where
  story_id is assigned by the matcher. Built incrementally per batch window;
  story_id assignment must be deterministic given the same inputs.
- `gold_narrative_lag_daily`: per story_id/day - news_first_seen,
  social_first_seen, lag_minutes, side_that_broke, plus mention velocity for
  the anomaly signal ("social spike, no news yet").
- The dangling `stg_gdelt_gkg` model is the intended entry point for theme
  parsing; it stays enabled so schema drift in bronze GKG surfaces early.

## Evaluation gate

Matcher changes are gated on a hand-labeled fixture set
(`tests/fixtures/matching/`): ~50 triplets labeled same/different story.
Precision target >= 0.9 before any matcher variant ships, because false
"same-story" merges silently corrupt the lag metric.

## Consequences

- Phase-2 ingesters should preserve raw title/summary text (they do) and keep
  GKG landed unexploded (it does) - both inputs to layer 1 remain available.
- Bias note: GDELT skews toward English/wire coverage and Reddit/Bluesky skew
  tech-Western; lag numbers are "coverage-lag within observed sources", not
  ground truth. Surface this caveat wherever the score is displayed.
