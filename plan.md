# Wikistream: Real-Time Edit War and Vandalism Detection

A streaming data platform built on Wikimedia EventStreams, Kafka, Spark Structured Streaming, and Iceberg.

**Status:** Planning
**Owner:** Hardik
**Target:** 3 weekends to a demoable v1

---

## 1. Thesis

Ground truth arrives late.

An edit is only known to be vandalism once a human reverts it, and that revert lands minutes to hours after the original edit, on a different stream, with no explicit pointer back to what it undid.

That single fact turns this from a Kafka tutorial into a real streaming systems problem:

- Delayed labels that must be joined back to events long after those events were processed
- Stateful stream-stream correlation with multi-hour watermarks and bounded state
- Retraction semantics when an edit scored clean is later reverted
- A detection model evaluated against labels that did not exist at detection time

Lead the README with this. It is the reason the project is not a toy.

---

## 2. Why this project

| Property | Why it matters |
|---|---|
| Free, no signup, no key, no geo-block | Zero friction, reproducible by anyone reading the repo |
| Genuinely unbounded, 24/7 | Not a replayed CSV pretending to be a stream |
| Real skew | Wikidata and Commons dominate; enwiki is a thin slice |
| Real late data | Ingest lag spikes happen naturally, no simulation needed |
| Real schema variety | Multiple streams with materially different schemas |
| Visual output | A live alert feed and contested-article leaderboard demo well |

---

## 3. Data sources

All free. No authentication. No rate limit on the stream itself.

### Primary streams

Base URL: `https://stream.wikimedia.org/v2/stream/{stream}`

| Stream | Use |
|---|---|
| `recentchange` | Main event feed. Edits, new pages, log actions across all wikis. |
| `revision-tags-change` | Carries `mw-revert`, `mw-undo`, `mw-rollback` tags. This is the label source. |
| `page-delete` | Optional. Deletions often follow severe vandalism. |
| `revision-visibility-change` | Optional. Revision suppression is a strong severity signal. |

Note: the `recentchange` schema differs substantially from the schema of the other
streams. Do not assume field parity. Handle them as separate typed pipelines.

### Removed / deprecated, do not build on these

- `mediawiki.revision-score` (ORES scores in-stream) was **removed in September 2023**.
  Most blog posts and tutorials for this project depend on it and are dead.
- ORES itself is being deprecated in favor of Lift Wing.
- The Lift Wing `goodfaith` and `damaging` revscoring models are themselves flagged for
  deprecation in favor of the revert-risk models.

Consequence: nothing scores the edits for you. You build the detection layer. That is the point.

### Optional enrichment

Lift Wing revert-risk inference API (`api.wikimedia.org/service/lw/inference/v1/models/...`).
Per-revision REST call, rate limited. Treat as a Phase 5 stream enrichment with async
batching, caching, and a circuit breaker. Not required for v1.

### Reference implementation to read, not import

`github.com/ChlodAlejandro/wikimedia-streams` (TypeScript, Apache-2.0).

Steal:
- The stream catalog and aliases
- The `lastEventId` resume pattern
- Canary event handling (these are liveness pings injected into the stream; filter them
  from analytics but count them as a health metric)
- The User-Agent policy requirement (Wikimedia requires a descriptive UA with contact info)
- `spec.json` as a source for generating Avro / Pydantic schemas

Ignore:
- Its client-side filtering API. Filter in Spark, not at the producer. Bronze must be a
  faithful tape of everything that arrived.

---

## 4. Architecture

```
Wikimedia EventStreams (SSE)
        |
        v
  [ producer ]  Python, sseclient, lastEventId checkpointing
        |
        v
     Kafka / Redpanda
   wiki.recentchange.raw   (24 partitions, key = hash(wiki, page_id))
   wiki.revision_tags.raw  (12 partitions, key = hash(wiki, page_id))
   wiki.dlq                (1 partition)
        |
        v
  Spark Structured Streaming
        |
        +--> BRONZE   raw payload + ingest_ts + kafka offset      (Iceberg, append only)
        |
        +--> SILVER   parsed, typed, deduped on (wiki, rev_id)    (Iceberg)
        |
        +--> revert linker    flatMapGroupsWithState, key = (wiki, page_id)
        |         |
        |         +--> wiki.revert_edges       (revert -> target revision)
        |         +--> wiki.delayed_labels     (label events, arrive hours late)
        |
        +--> detectors        edit war / velocity / actor
        |         |
        |         +--> wiki.alerts             (Kafka, for live dashboard)
        |
        +--> GOLD     scored edits, contested pages, actor reputation  (Iceberg)
                  |
                  v
            DuckDB  <--  FastAPI  <--  dashboard
                  ^
            Prometheus / Grafana (lag, state size, throughput, ingest lag)
```

### Stack

| Layer | Choice | Cost |
|---|---|---|
| Producer | Python 3.11, `sseclient-py` or `httpx`, `confluent-kafka` | Free |
| Broker | Redpanda (single binary, Kafka API compatible, no ZooKeeper) | Free |
| Schema | Confluent Schema Registry + Avro | Free |
| Stream processing | PySpark Structured Streaming | Free |
| Table format | Apache Iceberg | Free |
| Object store | MinIO locally, GCS in cloud | Free / pennies |
| Query | DuckDB over Iceberg/Parquet | Free |
| API | FastAPI | Free |
| Dashboard | React + Recharts, or Streamlit for speed | Free |
| Metrics | Prometheus + Grafana + Kafka Lag Exporter | Free |
| Orchestration | Dagster (compaction, backfill, expiry only) | Free |
| Local | docker-compose | Free |
| Cloud (optional, 2 weeks) | GKE Autopilot + GCS | ~$120/mo |

Total required spend: **$0**. Cloud deployment is optional and only for producing real
lag graphs and throughput screenshots.

---

## 5. Repo structure

```
wikistream/
  README.md                 <- the deliverable that gets read; write it last, carefully
  PLAN.md                   <- this file
  docker-compose.yml
  Makefile                  <- make up / make produce / make spark / make dashboard
  .env.example
  producer/
    __init__.py
    stream_client.py        <- SSE connect, reconnect, lastEventId checkpoint
    kafka_sink.py
    canary.py
    metrics.py
    main.py
  schemas/
    recentchange.avsc
    revision_tags.avsc
    generate_from_spec.py   <- pulls stream.wikimedia.org/?spec
  spark/
    common/
      session.py
      config.py
    bronze_ingest.py
    silver_parse.py
    revert_linker.py        <- the hard one, flatMapGroupsWithState
    detect_edit_war.py
    detect_velocity.py
    detect_actor.py
    gold_aggregate.py
  evaluation/
    label_join.py
    metrics_report.py       <- precision, recall, lead time
  serving/
    api.py
    queries.sql
  dashboard/
  infra/
    grafana/
    prometheus/
    k8s/
  docs/
    field_inventory.md      <- output of Phase 0, real observed schema
    decisions/              <- short ADRs, one per real tradeoff
  tests/
    test_revert_detection.py
    test_state_eviction.py
    fixtures/sample_events.jsonl
```

---

## 6. Kafka topic design

| Topic | Partitions | Key | Retention | Notes |
|---|---|---|---|---|
| `wiki.recentchange.raw` | 24 | `hash(wiki, page_id)` | 7d | Co-locates all edits to a page, preserves per-page order |
| `wiki.revision_tags.raw` | 12 | `hash(wiki, page_id)` | 7d | Same key so the linker can co-partition |
| `wiki.revert_edges` | 12 | `hash(wiki, page_id)` | 30d | Derived |
| `wiki.delayed_labels` | 12 | `hash(wiki, rev_id)` | 30d | Derived |
| `wiki.alerts` | 6 | `hash(wiki, page_id)` | 7d | Feeds dashboard |
| `wiki.dlq` | 1 | none | 30d | Poison messages with the parse error attached |

**Do not partition by `wiki`.** Wikidata alone would swamp a single partition and your
consumer lag graph would be one flat line and one hockey stick. Partitioning by page
distributes load and still gives per-article ordering, which is all the detectors need.

Record the partition-count reasoning in `docs/decisions/`. Interviewers ask.

---

## 7. Table schemas

### Bronze (`bronze.events_raw`)

Append only. Never transformed, never backfilled.

```
ingest_ts        timestamp     -- when the producer received it
kafka_topic      string
kafka_partition  int
kafka_offset     bigint
last_event_id    string        -- for resume auditing
payload          string        -- raw JSON, untouched
```
Partitioned by `days(ingest_ts)`.

### Silver (`silver.edits`)

```
wiki             string
page_id          bigint
page_title       string
namespace        int
rev_id           bigint
parent_rev_id    bigint
user_name        string
user_is_bot      boolean
user_is_anon     boolean
comment          string
byte_delta       int
event_ts         timestamp     -- event time, from the payload
ingest_ts        timestamp     -- arrival time
ingest_lag_ms    bigint        -- ingest_ts - event_ts, the money metric
```
Partitioned by `days(event_ts)`, sorted by `wiki, page_id`.
Deduped on `(wiki, rev_id)`.

### Gold

- `gold.scored_edits` : rev_id, detector scores, composite score, alert flag, scored_ts
- `gold.contested_pages` : wiki, page_id, window, revert_count, distinct_actors, war_score
- `gold.actor_reputation` : wiki, user, window, edits, reverted_count, revert_rate
- `gold.labels` : rev_id, was_reverted, label_ts, label_source, detection_lead_time_ms

---

## 8. Build plan

### Phase 0: Reconnaissance (2 hours) — do this first, no exceptions

Dump 2000 raw events to a file and read them. Trust no schema documentation, including
this file.

```python
import json, requests
UA = "wikistream/0.1 (https://github.com/<you>/wikistream; <email>)"
r = requests.get("https://stream.wikimedia.org/v2/stream/recentchange",
                 stream=True, headers={"User-Agent": UA})
```

Answer and write into `docs/field_inventory.md`:

- [ ] Observed events/sec, total and by wiki
- [ ] Share of volume from `wikidatawiki` and `commonswiki` vs `enwiki`
- [ ] Exact field list actually present on `recentchange`, with null rates
- [ ] Does `recentchange` carry tags, or is `revision-tags-change` mandatory?
- [ ] Is a content hash (sha1) present? This determines whether identity-revert
      detection is viable as a third signal.
- [ ] Are canary events present, and how are they distinguishable?
- [ ] Distribution of `event_ts` to `ingest_ts` lag

**Deliverable:** `docs/field_inventory.md`, committed. This document is itself a
portfolio artifact. It shows you validate assumptions instead of inheriting them.

---

### Phase 1: Producer (weekend 1, day 1)

**Build**
- SSE client with exponential backoff reconnect
- `lastEventId` persisted after every Kafka batch acknowledgment
- On startup, resume from persisted `lastEventId`
- Canary events filtered from the data path, counted as a liveness metric
- Descriptive User-Agent per Wikimedia policy (non-negotiable, you can get blocked)
- Malformed payloads to `wiki.dlq` with the exception text, never dropped silently
- Prometheus counters: received, published, dlq, canaries, reconnects, ingest_lag_ms

**Acceptance criteria**
- [ ] Runs 6 hours unattended without intervention
- [ ] `kill -9` mid-stream, restart, and the gap is bounded by the resume window
- [ ] Zero unhandled exceptions in the log
- [ ] `/metrics` endpoint scrapeable by Prometheus

---

### Phase 2: Bronze and Silver (weekend 1, day 2)

**Build**
- Bronze writer: Kafka to Iceberg, append only, no parsing
- Silver: parse, type, dedupe on `(wiki, rev_id)`, watermark on `event_ts`
- Carry both timestamps through. Their difference is your ingest lag series.
- Compaction job in Dagster (Iceberg small-file problem is real at this event rate)

**Acceptance criteria**
- [ ] Bronze row count equals producer published count, exactly
- [ ] Silver has zero duplicate `(wiki, rev_id)`
- [ ] Watermark configured and documented with a stated late-arrival tolerance
- [ ] Compaction keeps average file size above 64 MB

---

### Phase 3: Revert linking (weekend 2, day 1) — the hard part

Link a revert back to the revision it undid.

**Three signals, in order of reliability**

1. **Tags** (`mw-revert`, `mw-undo`, `mw-rollback`) from `revision-tags-change`.
   Most reliable. Arrives on a separate stream, later than the revert itself.
2. **Edit summary patterns** ("Undo revision N by User", "Reverted edits by").
   Fast, noisy, language-dependent. Use as a low-confidence signal only.
3. **Content hash identity** : if revision N's content hash equals revision N-2's on
   the same page, then N-1 was reverted. Only viable if Phase 0 confirmed a hash field
   exists.

**Implementation**

`flatMapGroupsWithState`, keyed on `(wiki, page_id)`, holding a bounded ring buffer of
the last K revisions per page (K = 20) with a TTL of 6 hours.

State growth is the real engineering problem. Millions of pages, the overwhelming
majority of which see one edit and never appear again.

- Evict on TTL, not just on watermark
- Cap K per page
- Emit state size as a gauge and put the Grafana panel in the README

**Outputs**
- `wiki.revert_edges` : (revert_rev_id, target_rev_id, method, confidence)
- `wiki.delayed_labels` : (target_rev_id, was_reverted=true, label_ts, source)

**Acceptance criteria**
- [ ] Unit tests over a hand-labeled fixture of 50 known revert sequences
- [ ] State size flat (not monotonically growing) over a 6 hour run
- [ ] Label latency distribution recorded: p50, p90, p99 seconds from edit to label

---

### Phase 4: Detection (weekend 2, day 2)

Three independent detectors on the silver stream. Weights in config, not code.

| Detector | Window | Key | Fires when |
|---|---|---|---|
| Edit war | Session, 30 min gap | `(wiki, page_id)` | >= 3 reverts among >= 2 distinct actors, alternating |
| Velocity anomaly | Sliding 5 min, 1 min slide | `(wiki, page_id)` | Edit count exceeds per-page EWMA baseline by k sigma |
| Suspicious actor | Tumbling 10 min | `(wiki, user)` | Anonymous or new account + large byte deltas + many distinct pages + high historical revert rate |

Composite score = weighted sum, thresholded, written to `wiki.alerts` and
`gold.scored_edits`.

**Design note:** the velocity detector needs a per-page baseline, which means yet more
state. Bound it: only track pages with more than N edits in the trailing window, evict
the long tail. Document this decision.

**Acceptance criteria**
- [ ] All three detectors emit on a 1 hour live run
- [ ] Alert rate is sane (single-digit per minute, not thousands)
- [ ] Config-driven thresholds, changeable without redeploy

---

### Phase 5: Evaluation (weekend 3, day 1)

The Phase 3 delayed labels are your ground truth. Join them back to Phase 4 scores.

Compute and publish:
- Precision, recall, F1 at several thresholds
- **Median detection lead time**: seconds between your alert and the human revert.
  This is the headline metric. It reframes the project from "classifier" to "product".
- False positive breakdown by wiki and by namespace
- A precision-recall curve in the README

Optional: add the Lift Wing revert-risk call as a stream enrichment and compare your
heuristics against it. Requires async batching, an LRU cache, a circuit breaker, and a
bypass path when the service is slow. Good talking point, not required for v1.

---

### Phase 6: Serving and demo (weekend 3, day 2)

- FastAPI over DuckDB reading gold Iceberg tables
- Dashboard: live alert feed, top contested articles, per-wiki volume, lag panels
- Grafana: consumer lag, state size, ingest lag, throughput
- Two-minute screen recording, embedded in the README

---

## 9. Two experiments that make this stand out

Most streaming repos ship a pipeline. Almost none ship evidence.

### Experiment A: the reconnect proof

1. Run the producer for 30 minutes
2. `kill -9` it, wait 60 seconds
3. Restart, resuming from persisted `lastEventId`
4. Show: no lost events within the resume window, duplicates deduped in silver, exact
   before/after row counts

Screenshot it. Put it in the README. This single experiment separates the repo from
every Kafka tutorial fork on GitHub.

### Experiment B: the load test

Live volume is only 50 to 150 events/sec, which is not an impressive throughput number.
Fix it honestly: build a replay producer that reads bronze and republishes at 10x, 50x,
and 100x speed with rewritten timestamps.

Publish:
- Sustained events/sec before consumer lag grows without bound
- p99 end-to-end latency at each multiplier
- State size at steady state
- Cost per million events

Be explicit that this is amplified replay, not live volume. Honesty here reads as
seniority, not weakness.

---

## 10. Metrics to publish in the README

| Metric | Where from |
|---|---|
| Sustained throughput (events/sec) | Experiment B |
| p99 end-to-end latency | Experiment B |
| Consumer lag under 10x replay | Grafana |
| Steady-state operator state size | Grafana |
| Ingest lag p50 / p99 | Silver |
| Label latency p50 / p99 | Phase 3 |
| Detection precision / recall | Phase 5 |
| Median detection lead time | Phase 5 |
| Cost per million events | Cloud billing |

---

## 11. Known risks and gotchas

| Risk | Mitigation |
|---|---|
| Canary events pollute metrics | Filter explicitly, count separately |
| Missing User-Agent gets you blocked | Descriptive UA with contact URL from day one |
| Wikidata swamps everything | Partition by page, not wiki. Consider a namespace filter in silver, never in bronze. |
| Revert linker state grows unbounded | TTL + per-page cap K + state size gauge |
| Iceberg small-file explosion | Scheduled compaction from day one, not as an afterthought |
| Low live volume looks unimpressive | Replay amplification, clearly labeled as such |
| Tutorials reference the removed `revision-score` stream | Ignore them; that stream is gone |
| Cloud IP blocks | Wikimedia is generally fine, but keep the local path working as the fallback |

---

## 12. Definition of done for v1

- [ ] `docker-compose up` brings the whole stack up on a laptop
- [ ] `make demo` runs producer, Spark jobs, and dashboard together
- [ ] 24 hour unattended run completed with no manual intervention
- [ ] Reconnect proof documented with screenshots
- [ ] Load test numbers published
- [ ] Precision, recall, and lead time reported against delayed labels
- [ ] README opens with the delayed-label thesis, not with "this project uses Kafka"
- [ ] 4 to 6 short ADRs in `docs/decisions/`
- [ ] Two-minute demo recording

---

## 13. Stretch ideas (not v1)

- Flink implementation of the revert linker, benchmarked against the Spark version, to
  make the micro-batch vs true-streaming tradeoff a lived experience rather than a
  talking point
- Graph layer: actor-to-actor revert graph, community detection on coordinated editing
  (natural extension of prior GNN work)
- Feature store split: online Redis for live scoring, offline Iceberg for training, with
  a point-in-time correctness proof against the delayed labels
- Multilingual comparison: does edit-war behavior differ structurally across language wikis