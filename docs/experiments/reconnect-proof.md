# Experiment A: Reconnect Proof (Phase 1)

Run on 2026-08-01 against the live Wikimedia stream, using `scripts/dry_run_stream.py`
(the real `StreamClient` + checkpointing code, with a fake Kafka sink standing in for
Redpanda — no local broker was available in this environment; see caveat below).

## Procedure

1. Started the producer against `recentchange` + `mediawiki.revision-tags-change` with
   a fresh checkpoint.
2. Let it run ~15s, confirming the checkpoint file was advancing.
3. Hard-killed the process (`Stop-Process -Force`, the Windows equivalent of `kill -9` —
   no graceful shutdown, no signal handler runs).
4. Verified the checkpoint file on disk survived intact.
5. Restarted the producer against the same checkpoint path.
6. Confirmed it logged `Resuming from checkpoint: ...` with the pre-kill `Last-Event-ID`,
   reconnected successfully (Wikimedia accepted the resume header), and immediately
   resumed publishing with zero DLQ events.

## Result

```
--- checkpoint before kill ---
{"last_event_id": "[{...eqiad.mediawiki.recentchange...\"timestamp\":1785601559681}, ...]", "saved_at": 1785601561.30}

[hard kill — Stop-Process -Force, no graceful shutdown]

--- checkpoint survived kill -9 intact ---
{"last_event_id": "[{...eqiad.mediawiki.recentchange...\"timestamp\":1785601566243}, ...]", "saved_at": 1785601567.92}

--- restart ---
INFO producer.stream_client: Resuming from checkpoint: [{...timestamp":1785601566243...}]
INFO producer.stream_client: Connected to https://stream.wikimedia.org/v2/stream/recentchange,mediawiki.revision-tags-change

--- dry run results (8s) ---
published (by topic): {'wiki.revision_tags.raw': 255, 'wiki.recentchange.raw': 594}
dlq (by reason):      {}
```

The checkpoint's atomic write (write to `.tmp`, then `os.replace`) meant the hard kill
never left a corrupt or partial checkpoint file — `Checkpoint.load()` either gets the
last fully-written state or nothing, never a half-written JSON blob.

## Update: real Kafka delivery confirmed

At the time this was written, Docker wasn't available, so this only proved the SSE
reconnect mechanics with a fake sink. Since then, a real broker was stood up without
Docker (native Kafka via WSL — see `infra/wsl-kafka/`), and `producer/main.py` was run
against it directly. See `docs/experiments/kafka-end-to-end.md` for the real delivery
numbers: all 24 `wiki.recentchange.raw` partitions and all 12 `wiki.revision_tags.raw`
partitions populated, zero DLQ.

## Update 2: kill -9 re-run against the real broker (2026-08-01)

Repeated the same procedure, this time with the real `KafkaSink` against the WSL-hosted
broker instead of a fake sink:

1. Ran `producer/main.py` for 15s (1850 events published, `wiki.recentchange.raw`
   partitions 8/9 at 713/726)
2. Hard-killed both processes (`Stop-Process -Force` on the `uv run` wrapper and the
   actual venv python — `uv run` spawns two processes on Windows, both needed killing)
3. Checkpoint file survived intact, `saved_at` timestamp matching the last
   checkpoint-interval boundary before the kill
4. Broker-side offsets confirmed real delivery happened before the kill (partitions 8/9
   grew to 863/816) — zero DLQ
5. Restarted — logged `Resuming from checkpoint` with the pre-kill `Last-Event-ID`,
   reconnected, and resumed publishing (6950 cumulative after ~22s, a burst — see note
   below). Zero DLQ throughout, including after the restart's connection hiccup.

**Unplanned bonus finding:** the restart hit a real ~30-45s window of
`Connect to ipv4#127.0.0.1:9092 failed` errors before stabilizing (see
`infra/wsl-kafka/README.md` for why — WSL2 network dormancy). The SSE side kept
receiving from Wikimedia the whole time (unaffected, since that's a real internet
connection), and librdkafka buffered those events locally rather than dropping them,
flushing the whole backlog once the Kafka connection recovered — which is why the
published count jumped to 6950 in a short window rather than climbing smoothly. This
wasn't planned as part of this test, but it's a real demonstration of the producer
surviving a live Kafka-side outage with zero data loss, on top of the surviving-a-hard-kill
proof this experiment set out to get.
