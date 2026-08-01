# ADR 0002: silver.edits only covers type == "edit"

**Status:** Accepted
**Date:** 2026-08-01

## Context

`recentchange` carries several event types in one stream: `edit`, `new` (page
creation), `log` (moves, deletions, blocks, protection, etc.), and `categorize`. These
have materially different, partially-overlapping field sets — `log` events in
particular carry a `log_params` nested object with type-specific fields (confirmed in
`docs/field_inventory.md`: `log_params.img_sha1`, `log_params.action`, etc., present on
only ~3% of events with a long tail of sparse sub-fields).

## Decision

`spark/silver_parse.py`'s `silver.edits` table filters to `type == "edit"` only. `new`,
`log`, and `categorize` events are parsed by bronze (they're in the untouched tape) but
not carried into silver in v1.

## Consequence

Revert detection (Phase 3) targets edits specifically — reverts are edits, and the
revert-linking signals (tags, edit summaries, content hash) are all edit-level
concepts. Page deletions and moves are a secondary signal for severity (plan.md
mentions `page-delete` as an optional Phase 1 stream) but aren't needed for the core
detection loop, so deferring them costs nothing for v1's critical path.

If a future phase wants log-type events (e.g., to correlate deletions with detected
vandalism), they're still in bronze and can be parsed into a separate
`silver.page_events` table without touching `silver.edits`' schema — the two-namespace
split (recentchange vs revision-tags-change, see ADR 0001) already establishes the
pattern of one silver table per event shape rather than forcing a union.
