# Phase 2: Bronze and Silver

**Goal:** Land raw Kafka events into Iceberg untouched (bronze), then produce a clean, deduped, typed table with ingest lag tracked (silver).

**Why second:** The revert linker in Phase 3 reads from silver. If dedup and watermarking aren't right here, every downstream state computation is corrupted quietly.

**Prerequisite:** [Phase 1](phase-1-recon-and-producer.md) producer running and publishing to Kafka.

---

## Build

**Bronze writer**
- [ ] Kafka to Iceberg, append only, no parsing, no transformation
- [ ] Schema: `ingest_ts, kafka_topic, kafka_partition, kafka_offset, last_event_id, payload (raw JSON string)`
- [ ] Partitioned by `days(ingest_ts)`

**Silver**
- [ ] Parse and type the raw payload
- [ ] Dedupe on `(wiki, rev_id)`
- [ ] Watermark on `event_ts`, with a documented late-arrival tolerance
- [ ] Carry both `event_ts` (from payload) and `ingest_ts` (arrival time) — their difference is `ingest_lag_ms`, the core lag metric for the whole project
- [ ] Schema: `wiki, page_id, page_title, namespace, rev_id, parent_rev_id, user_name, user_is_bot, user_is_anon, comment, byte_delta, event_ts, ingest_ts, ingest_lag_ms`
- [ ] Partitioned by `days(event_ts)`, sorted by `wiki, page_id`

**Compaction**
- [ ] Scheduled compaction job (Dagster, or a simple cron script for v1) — Iceberg small-file explosion is real at this event rate and gets painful fast if deferred

---

## Acceptance criteria

- [ ] Bronze row count equals producer published count, exactly
- [ ] Silver has zero duplicate `(wiki, rev_id)`
- [ ] Watermark configured and documented with a stated late-arrival tolerance
- [ ] Compaction keeps average file size above 64 MB

---

## Definition of done for Phase 2

- [ ] Bronze and silver Iceberg tables live and queryable (DuckDB or Spark SQL)
- [ ] Row-count parity proof between producer and bronze
- [ ] Ingest lag distribution (p50/p99) computed once as a sanity check
- [ ] Compaction running on a schedule, not manually triggered

**Next:** [Phase 3 — Revert Linker](phase-3-revert-linker.md)
