# Phase 2: Bronze and Silver

**Goal:** Land raw Kafka events into Iceberg untouched (bronze), then produce a clean, deduped, typed table with ingest lag tracked (silver).

**Why second:** The revert linker in Phase 3 reads from silver. If dedup and watermarking aren't right here, every downstream state computation is corrupted quietly.

**Prerequisite:** [Phase 1](phase-1-recon-and-producer.md) producer running and publishing to Kafka.

---

**Local runtime:** PySpark via WSL (`infra/wsl-spark/`), no Docker — same rationale as
Phase 1's Kafka setup. Separate `uv`-managed Python env from the Kafka install, reusing
its JDK. See `infra/wsl-spark/README.md`.

## Build

**Bronze writer** (`spark/bronze_ingest.py`)
- [x] Kafka to Iceberg, append only, no parsing, no transformation
- [x] Schema: `ingest_ts, kafka_topic, kafka_partition, kafka_offset, payload (raw JSON string)` — `last_event_id` dropped from the per-row schema; `kafka_offset` serves the same resume-auditing purpose and the producer's own checkpoint already tracks `last_event_id` globally
- [x] Partitioned by `days(ingest_ts)`

**Silver** (`spark/silver_parse.py`) — two separate typed tables, not one, per §3's
"handle as separate typed pipelines" instruction:
- [x] Parse and type the raw payload — `silver.edits` (from `recentchange`, `type == "edit"` only, see `docs/decisions/0002-silver-edits-scope.md`) and `silver.revision_tags` (from `revision-tags-change`)
- [x] Dedupe on `(wiki, rev_id)`
- [x] Watermark on `event_ts`, 2-hour late-arrival tolerance (`spark/common/config.py`)
- [x] Carry both `event_ts` and `ingest_ts` — `ingest_lag_ms` computed and verified against real data
- [x] `silver.edits` schema matches plan, with `page_id` swapped for `page_title` (recentchange has no `page_id` — ADR 0001) and `user_is_anon` derived via a regex heuristic (recentchange has no anon flag — see the experiment doc for a real bug this caught)
- [x] Partitioned by `days(event_ts)`

**Compaction** (`spark/compact.py`)
- [x] Iceberg `rewrite_data_files` procedure wired up and runs cleanly
- [ ] Not yet scheduled — manual trigger only (`infra/wsl-spark/run_compact.sh`)

---

## Acceptance criteria

- [x] Bronze row count equals producer published count, exactly — 23,626 = 23,626, see `docs/experiments/phase-2-bronze-silver.md`
- [x] Silver has zero duplicate `(wiki, rev_id)` — verified on both silver tables against real data
- [x] Watermark configured and documented with a stated late-arrival tolerance — 2 hours
- [ ] Compaction keeps average file size above 64 MB — mechanism works, unverified at dev data scale

---

## Definition of done for Phase 2

- [x] Bronze and silver Iceberg tables live and queryable (Spark SQL — `infra/wsl-spark/run_query.sh`)
- [x] Row-count parity proof between producer and bronze
- [x] Ingest lag distribution (p50/p99) computed — and the naive number turned out to need a real explanation, see the experiment doc
- [ ] Compaction running on a schedule, not manually triggered

**Real results, bugs found and fixed, and the full writeup:** `docs/experiments/phase-2-bronze-silver.md`

**Next:** [Phase 3 — Revert Linker](phase-3-revert-linker.md)
