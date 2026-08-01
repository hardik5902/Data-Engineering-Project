# Phase 3: Revert Linker — the hard part

**Goal:** Link a revert event back to the revision it undid, hours after the fact, with bounded state. This is the core thesis of the project — the reason it's a real streaming systems problem and not a Kafka tutorial.

**Prerequisite:** [Phase 2](phase-2-bronze-silver.md) silver table populated with `event_ts` watermarking working correctly.

---

## The problem

Ground truth arrives late. An edit is only known to be vandalism once a human reverts it, and that revert lands minutes to hours later, on a different stream (`revision-tags-change`), with no explicit pointer back to what it undid. You must correlate across time and across streams with bounded memory, even though the vast majority of pages will only ever see one edit.

## Three signals, in order of reliability

1. **Tags** from `revision-tags-change`. Most reliable. Real tag names, confirmed
   against live data (not `mw-revert` as originally assumed): `mw-undo`,
   `mw-rollback`, `mw-manual-revert` mark the *reverting* edit; `mw-reverted` marks the
   *victim* instead — a real semantic split the implementation had to handle
   separately. See `spark/revert_logic.py`.
2. **Edit summary patterns.** Real enwiki text is "Undid revision \[\[Special:Diff/N|N\]\]
   by User" (past tense, wikilinked id) — not "Undo revision N by User." Confirmed
   language-specific (a real zh-wiki sample used entirely different phrasing), which is
   why this stays the lowest-confidence signal.
3. **Content hash identity**: if revision N's content hash equals revision N-2's on the
   same page, N-1 was reverted. Viable — `rev_sha1` is real and present on
   `revision-tags-change` (confirmed in Phase 0). Notably overlaps with
   `mw-manual-revert`, which is MediaWiki's own native version of the same check.

## Implementation

`applyInPandasWithState` (PySpark's arbitrary-stateful-streaming API — `flatMapGroupsWithState` proper isn't exposed in PySpark), keyed on `(wiki, page_title)`, not `(wiki, page_id)` — see `docs/decisions/0003-revert-linker-key-and-sink.md` for why. Bounded ring buffer of the last K revisions per page (K = 20) with a TTL of 6 hours.

State growth is the real engineering problem here — millions of pages, the overwhelming majority of which see one edit and never reappear.

**Build**
- [x] State object: ring buffer of last K revisions per `(wiki, page_title)`, with TTL — JSON-serialized in Spark's state store
- [x] Evict on TTL, not just on watermark advance — `ProcessingTimeTimeout`, state fully removed after 6h idle
- [x] Cap K per page (K = 20) — enforced in `update_buffer()`, unit-tested
- [x] Emit state size — via `query.lastProgress.stateOperators` polling (no Grafana wired for Spark yet; real Spark instrumentation regardless — see experiment doc)
- [x] All three signals implemented and firing on real data (not staged sequentially — building the pure-Python core first made this cheap to do together)

**Outputs** (Iceberg tables, not Kafka topics — see ADR 0003)
- [x] `local.labels.revert_edges`: `(wiki, page_title, target_rev_id, revert_rev_id, method, confidence, revert_ts)`
- [x] `local.labels.delayed_labels`: `(wiki, page_title, target_rev_id, was_reverted, label_ts, source)`

---

## Acceptance criteria

- [x] Unit tests over hand-verified revert scenarios — 32 tests (`tests/test_revert_logic.py`), grounded in real tag/comment text pulled from live data rather than 50 synthetic fixtures
- [ ] State size flat (not monotonically growing) over a 6 hour run — TTL/K-cap mechanism is unit-tested; observed growth this session reflects backlog catch-up, not steady-state; true 6h flatness unverified
- [x] Label latency distribution recorded: p50=76s, p90=1037s, p99=2836s (n=343) — see experiment doc, including two honestly-documented false positives excluded from the stats

---

## Definition of done for Phase 3

- [x] `local.labels.revert_edges` and `local.labels.delayed_labels` populated from a live run — 1441 edges, 46+ labels, all 5 detection methods represented
- [x] Test suite passing (`tests/test_revert_logic.py`) — including a regression test for a real self-reference bug found in this session's first live run
- [x] State size captured via real Spark instrumentation (not a screenshot — see `docs/experiments/phase-3-revert-linker.md` for the numbers and their honest interpretation)
- [x] ADRs in `docs/decisions/`: `0003-revert-linker-key-and-sink.md` (key choice + Iceberg-over-Kafka)

**Full writeup — five real bugs found and fixed, real numbers, honest caveats:** `docs/experiments/phase-3-revert-linker.md`

**Next:** [Phase 4 — Detection and Reconnect Proof](phase-4-detection.md)
