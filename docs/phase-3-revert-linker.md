# Phase 3: Revert Linker — the hard part

**Goal:** Link a revert event back to the revision it undid, hours after the fact, with bounded state. This is the core thesis of the project — the reason it's a real streaming systems problem and not a Kafka tutorial.

**Prerequisite:** [Phase 2](phase-2-bronze-silver.md) silver table populated with `event_ts` watermarking working correctly.

---

## The problem

Ground truth arrives late. An edit is only known to be vandalism once a human reverts it, and that revert lands minutes to hours later, on a different stream (`revision-tags-change`), with no explicit pointer back to what it undid. You must correlate across time and across streams with bounded memory, even though the vast majority of pages will only ever see one edit.

## Three signals, in order of reliability

1. **Tags** (`mw-revert`, `mw-undo`, `mw-rollback`) from `revision-tags-change`. Most reliable. Arrives later than the revert itself, on a separate stream.
2. **Edit summary patterns** ("Undo revision N by User", "Reverted edits by"). Fast, noisy, language-dependent. Use as a low-confidence signal only.
3. **Content hash identity**: if revision N's content hash equals revision N-2's on the same page, N-1 was reverted. Only viable if Phase 1 recon confirmed a hash field exists.

## Implementation

`flatMapGroupsWithState`, keyed on `(wiki, page_id)`, holding a bounded ring buffer of the last K revisions per page (K = 20) with a TTL of 6 hours.

State growth is the real engineering problem here — millions of pages, the overwhelming majority of which see one edit and never reappear.

**Build**
- [ ] State object: ring buffer of last K revisions per `(wiki, page_id)`, with TTL
- [ ] Evict on TTL, not just on watermark advance
- [ ] Cap K per page (K = 20 to start)
- [ ] Emit state size as a Prometheus gauge
- [ ] Implement signal 1 (tags) first — it's the reliable one; add 2 and 3 only once 1 works end to end

**Outputs**
- [ ] `wiki.revert_edges`: `(revert_rev_id, target_rev_id, method, confidence)`
- [ ] `wiki.delayed_labels`: `(target_rev_id, was_reverted=true, label_ts, source)`

---

## Acceptance criteria

- [ ] Unit tests over a hand-labeled fixture of 50 known revert sequences
- [ ] State size flat (not monotonically growing) over a 6 hour run
- [ ] Label latency distribution recorded: p50, p90, p99 seconds from edit to label

---

## Definition of done for Phase 3

- [ ] `wiki.revert_edges` and `wiki.delayed_labels` populated from a live run
- [ ] Hand-labeled fixture test suite passing (`tests/test_revert_detection.py`)
- [ ] State-size-over-time graph captured (flat line, not a slope) — this is a portfolio artifact, save the screenshot
- [ ] Short ADR in `docs/decisions/` explaining the K and TTL choice

**Next:** [Phase 4 — Detection and Reconnect Proof](phase-4-detection.md)
