# Phase 1: Reconnaissance + Producer

**Goal:** Prove you can reliably get real Wikimedia edit events into Kafka, with zero data loss across restarts.

**Why first:** Everything downstream (bronze, silver, revert linking, detection) is worthless if the ingestion layer drops events or you build against a schema that doesn't match reality. This phase produces the raw fuel and the first piece of portfolio evidence (the field inventory).

---

## 1a. Reconnaissance (do this before writing any pipeline code)

Dump ~2000 raw events and read them by hand. Trust nothing from the plan or from blog posts — verify against the live stream.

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
- [ ] Is a content hash (sha1) present? (determines whether identity-revert detection is viable later)
- [ ] Are canary events present, and how are they distinguishable?
- [ ] Distribution of `event_ts` to `ingest_ts` lag

**Deliverable:** `docs/field_inventory.md`, committed.

---

## 1b. Producer

**Build**
- [ ] SSE client with exponential backoff reconnect
- [ ] `lastEventId` persisted after every Kafka batch acknowledgment
- [ ] On startup, resume from persisted `lastEventId`
- [ ] Canary events filtered from the data path, counted as a liveness metric
- [ ] Descriptive User-Agent per Wikimedia policy (non-negotiable — you can get blocked without one)
- [ ] Malformed payloads routed to `wiki.dlq` with the exception text, never dropped silently
- [ ] Prometheus counters: received, published, dlq, canaries, reconnects, ingest_lag_ms

**Topics to create**

| Topic | Partitions | Key | Retention |
|---|---|---|---|
| `wiki.recentchange.raw` | 24 | `hash(wiki, page_id)` | 7d |
| `wiki.revision_tags.raw` | 12 | `hash(wiki, page_id)` | 7d |
| `wiki.dlq` | 1 | none | 30d |

Do not partition by `wiki` — Wikidata alone would swamp a single partition. Partitioning by page distributes load and preserves per-article ordering, which is what the revert linker needs later.

**Acceptance criteria**
- [ ] Runs 6 hours unattended without intervention
- [ ] `kill -9` mid-stream, restart, and the gap is bounded by the resume window
- [ ] Zero unhandled exceptions in the log
- [ ] `/metrics` endpoint scrapeable by Prometheus

**Deliverable / proof of work:** the reconnect experiment (kill -9, restart, show no lost events within the resume window). Screenshot it — this is the single piece of evidence that separates this repo from every other Kafka tutorial fork.

---

## Definition of done for Phase 1

- [ ] `docs/field_inventory.md` committed
- [ ] Producer running against live `recentchange` and `revision-tags-change` streams
- [ ] Reconnect proof captured (before/after event counts, screenshot)
- [ ] Prometheus metrics exposed and scraped

**Next:** [Phase 2 — Bronze and Silver](phase-2-bronze-silver.md)
