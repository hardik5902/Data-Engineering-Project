# End-to-end Kafka delivery (Phase 1)

Run on 2026-08-01: `producer/main.py` against the live Wikimedia stream, publishing to a
real Kafka broker (native Kafka via WSL — no Docker, see `infra/wsl-kafka/`).

## Setup

1. `wsl -d Ubuntu -- bash infra/wsl-kafka/install.sh` — one-time JDK + Kafka install
2. `wsl -d Ubuntu -- /home/<user>/wikistream-kafka/setup_and_run.sh` — format + start broker
3. `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` in `.env`
4. `uv run python scripts/create_topics.py` — created `wiki.recentchange.raw` (24
   partitions), `wiki.revision_tags.raw` (12 partitions), `wiki.dlq` (1 partition)
5. `uv run python -m producer.main` — ran for ~35s against live traffic

## Result

Per-partition offsets after the run (`infra/wsl-kafka/check_topics.sh`):

```
wiki.recentchange.raw:  24/24 partitions populated, totals ranging 72-207 msgs/partition
wiki.revision_tags.raw: 12/12 partitions populated, totals ranging 96-120 msgs/partition
wiki.dlq:               0 messages
```

Partition spread is even, not concentrated on one partition — confirms the
`hash(wiki, title)` / `hash(wiki, page_id)` keying (see
`docs/decisions/0001-partition-key.md`) is actually distributing load rather than just
being theoretically correct.

Sample message consumed from `wiki.recentchange.raw` confirms the envelope shape:

```json
{"ingest_ts": 1785602899.19, "payload": {"$schema": "/mediawiki/recentchange/1.0.0", "meta": {...}, "wiki": "enwiktionary", "title": "Category:Pages_with_13_entries", ...}}
```

Matches `producer/main.py`'s `on_event`: `{"ingest_ts": ..., "payload": <raw Wikimedia event>}`.

## What this proves vs. doesn't

Proves: real SSE → real Kafka delivery, correct topic routing by `meta.stream`, correct
partition keying, zero data loss to the DLQ over a live run.

Doesn't yet prove: the kill -9 / restart resume test (`docs/experiments/reconnect-proof.md`)
against this real broker specifically — that was only run against a fake sink. Also
doesn't cover sustained multi-hour operation (Phase 1's 6-hour unattended acceptance
criterion) or bronze/silver ingestion (Phase 2, not started).
