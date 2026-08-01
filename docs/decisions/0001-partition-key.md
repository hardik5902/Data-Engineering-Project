# ADR 0001: Partition key differs per raw topic

**Status:** Accepted
**Date:** 2026-08-01

## Context

`plan.md` assumed a uniform `hash(wiki, page_id)` partition key across all raw Kafka
topics, so that a page's events co-locate on one partition for both `recentchange.raw`
and `revision_tags.raw`.

Phase 0 recon (`scripts/recon.py`, see `docs/field_inventory.md`) showed this is wrong:
`recentchange` events carry no `page_id` field at all — only `title`, `namespace`, and
`wiki`. Confirmed against 1366 live `recentchange` events, 0% had `page_id`.
`revision-tags-change` events do carry `page_id` (100% presence in the same sample).

## Decision

- `wiki.recentchange.raw` partitions on `hash(wiki, title)`.
- `wiki.revision_tags.raw` partitions on `hash(wiki, page_id)`.

Both still give per-article ordering and co-location within their own topic, which is
what the producer and downstream consumers need. `title` is a stable-enough identifier
for partitioning purposes (page moves are rare relative to edit volume and are
themselves logged as `recentchange` events).

## Consequence

The revert linker (Phase 3, `flatMapGroupsWithState` keyed on `(wiki, page_id)`) reads
from **silver**, not directly from the raw topics — so this only matters for the
producer's partitioning logic, not for Phase 3's state key. Silver parsing must resolve
a canonical page identity so `(wiki, page_id)` grouping is possible downstream; where
`recentchange` rows lack `page_id`, silver will need to backfill it (e.g. by joining
against a page title→id lookup, or by carrying `title` through and only keying on
`page_id` for streams that have it — revisit once Phase 2 is underway).
