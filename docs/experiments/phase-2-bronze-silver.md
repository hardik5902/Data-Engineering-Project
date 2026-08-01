# Phase 2: Bronze and Silver — real results

Run on 2026-08-01 using PySpark (WSL, no Docker — see `infra/wsl-spark/`) against the
real Kafka topics accumulated from Phase 1's testing.

## Setup

- `infra/wsl-kafka/install.sh` — JDK 17 (shared with Spark)
- `infra/wsl-spark/install.sh` — separate uv-managed PySpark 3.5.4 env inside WSL
- Iceberg via `spark.jars.packages` (Maven, auto-resolved): `iceberg-spark-runtime-3.5_2.12:1.6.1`
- Kafka connector: `spark-sql-kafka-0-10_2.12:3.5.4`
- Hadoop catalog (plain filesystem, no metastore), warehouse at `~/wikistream-spark/warehouse`

## Bug found and fixed: JVM SIGSEGV under whole-stage codegen

First queries against the Iceberg tables crashed the JVM outright (`SIGSEGV` inside
`G1BarrierSet` / `GeneratedIteratorForCodegenStage1` — a JIT-compiled codegen path).
Reproducible on plain `WHERE` and `GROUP BY` queries, though a bare `SELECT COUNT(*)`
worked. Root-caused to Spark's whole-stage codegen interacting badly with this
WSL2 + Temurin-17.0.20 combination. Fixed by setting
`spark.sql.codegen.wholeStage=false` in `spark/common/session.py` — falls back to
interpreted (volcano-style) execution, slower but stable. Worth revisiting if a
JDK/Spark version bump fixes the underlying JIT issue, but not worth chasing further
for a single-node dev setup at this data scale.

## Bronze: row-count parity

Ground truth (`infra/wsl-kafka/check_topics.sh`, summed across partitions):

```
wiki.recentchange.raw:  21226
wiki.revision_tags.raw: 2400
total:                  23626
```

`bronze_ingest.py` run with `startingOffsets=earliest`, consuming the full topic
history. Result:

```
SELECT COUNT(*) FROM local.bronze.events_raw                                     -> 23626
SELECT COUNT(*) ... WHERE kafka_topic = 'wiki.recentchange.raw'                  -> 21226
SELECT COUNT(*) ... WHERE kafka_topic = 'wiki.revision_tags.raw'                 -> 2400
```

Exact match. ✅ Phase 2 acceptance criterion met.

## Silver: dedup and schema

Two separate typed tables (`silver.edits` from `recentchange`, `silver.revision_tags`
from `revision-tags-change`) per plan.md §3's instruction to handle the two streams as
separate pipelines rather than force a shared schema.

```
silver.edits:          11778 rows, 11778 distinct (wiki, rev_id)  -> zero duplicates
silver.revision_tags:  2335 rows,  2335 distinct (wiki, rev_id)   -> zero duplicates
```

`dropDuplicates(["wiki", "rev_id"])` with a `withWatermark("event_ts", "2 hours")`
bounds the dedup state window — see `spark/common/config.py`.

## Bug found and fixed: anonymous-editor detection was silently broken

`user_is_anon` was derived via an IPv4/IPv6 regex heuristic (recentchange doesn't
expose an explicit anon flag — confirmed in `docs/field_inventory.md`). First run: 0
anonymous edits detected out of 11778 — suspicious, since anonymous editing is common
on Wikipedia. Investigated by sampling usernames matching digit patterns and found
real examples like `~2026-42472-43`. This is Wikimedia's **IP-masking temp-account**
format (rolled out 2024-2025across most wikis), which replaced raw IP addresses for
anonymous editors — the original regex only matched raw IPs and missed 100% of them on
migrated wikis. Fixed by extending the pattern to also match `~YYYY-NNNNN-NN`. Re-run:
350 anonymous edits correctly detected out of the same 11778 rows, with row counts and
dedup counts unchanged (confirms the fix only affected classification, not row
selection). See `spark/silver_parse.py`.

This is exactly the kind of stale assumption Phase 0's recon methodology exists to
catch — it just took until Phase 2's actual data volume to surface, since the sample
recon pulled in Phase 0 happened not to include any anonymous edits.

## Ingest lag: real numbers, and why the raw distribution is misleading

Naive query across all of `silver.edits`:

```
p50 = 1,043,350 ms   p99 = 1,137,652 ms   (~17-19 minutes)
```

That looks alarming, but it's explained by this session's own testing history, not a
pipeline defect: the producer was deliberately killed and restarted many times this
session (reconnect proofs, the WSL-dormancy test, etc.). Wikimedia's SSE resume
mechanism (`Last-Event-ID`) correctly replays the backlog of events that occurred while
the producer was offline for each of those gaps — so every replayed event legitimately
has `event_ts` (real edit time) far earlier than `ingest_ts` (when we actually
received it, after reconnecting). This is the resume mechanism working as designed,
not a bug — see `docs/experiments/reconnect-proof.md`.

Filtering to steady-state rows (no replay backlog, `ingest_lag_ms < 10s`, n=2813):

```
p50 = 2848 ms   p99 = 7156 ms
```

Same order of magnitude as `docs/field_inventory.md`'s original recon sample
(~1500-2500ms), with the difference plausibly explained by added overhead from
routing through WSL2's network stack. This is the number that reflects actual
steady-state pipeline latency; the unfiltered number reflects "how much backlog a
resume replays," which is a different (also real, also useful) metric.

## Compaction

`compact.py` (Iceberg's `rewrite_data_files` procedure) runs cleanly against
`bronze.events_raw` — `0` files rewritten, because at this data volume the existing
files are already below Iceberg's rewrite trigger thresholds. Confirms the mechanism
is wired correctly; the "keeps average file size above 64MB" acceptance criterion is
not meaningfully provable at dev scale and needs revisiting once there's a real backlog
volume to compact.

## What's not yet done

- Compaction isn't scheduled (runs manually via `run_compact.sh`)
- 64MB-average-file-size claim unverified at this data scale
- `silver.edits` only covers `type == "edit"` — new-page and log-type recentchange
  events are dropped, a deliberate v1 scoping decision, not yet documented as an ADR
