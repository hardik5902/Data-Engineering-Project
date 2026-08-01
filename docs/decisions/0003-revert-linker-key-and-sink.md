# ADR 0003: Revert linker keys on `(wiki, page_title)`; labels land in Iceberg, not Kafka

**Status:** Accepted
**Date:** 2026-08-01

## Context

Two open questions carried over from earlier phases:

1. ADR 0001 flagged that `recentchange` has no `page_id`, and deferred the question of
   what key the revert linker (which plan.md specifies as keyed on `(wiki, page_id)`)
   would actually group on, pending Phase 3.
2. plan.md's architecture diagram shows `wiki.revert_edges` and `wiki.delayed_labels`
   as Kafka topics, feeding Phase 4's detectors as a live stream.

## Decision

**Key on `(wiki, page_title)`.** Both `silver.edits` and `silver.revision_tags` carry
`page_title` (confirmed in their real schemas — see `docs/phase-2-bronze-silver.md`),
so it's the one identifier both streams share. `page_id` (present only on
`revision-tags-change`) is carried through as a field on individual events but isn't
used as the grouping key, since recentchange-only edits wouldn't have one to group by.

**Write `labels.revert_edges` and `labels.delayed_labels` as Iceberg tables**, not
Kafka topics. Iceberg tables already support streaming reads (proven in
`silver_parse.py` reading `bronze.events_raw`), so Phase 4 can consume them the exact
same way silver consumes bronze — no functional loss versus a Kafka topic for this
project's purposes, and one fewer moving part (no new topics, no second serialization
format to maintain alongside the existing Iceberg schema evolution story).

## Consequence

A revision's own `page_id` (when known, i.e. it appeared on `revision-tags-change`) is
available in the raw data for later joins, but the revert linker's state is scoped per
`page_title`, not `page_id`. A page rename would appear as two different keys in state
during the transition — this is a known, accepted gap (page renames are rare relative
to edit volume, the same argument ADR 0001 made about partitioning).

Using Iceberg instead of Kafka for labels means Phase 4 won't get labels via a
Kafka consumer group — it'll read them the same way every other layer of this pipeline
reads its upstream table. If a future phase needs true pub/sub fan-out to multiple
independent non-Spark consumers, this decision would need revisiting.
