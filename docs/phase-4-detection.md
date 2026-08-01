# Phase 4: Detection

**Goal:** Score edits in near-real-time using three independent detectors, producing alerts and a gold table you can query. This is the point where the project becomes demoable end to end.

**Prerequisite:** [Phase 3](phase-3-revert-linker.md) revert linker producing `wiki.revert_edges` (used later for evaluation, not required to fire detectors).

---

## Detectors

Three independent detectors on the silver stream. Weights in config, not code.

| Detector | Window | Key | Fires when |
|---|---|---|---|
| Edit war | Session, 30 min gap | `(wiki, page_id)` | >= 3 reverts among >= 2 distinct actors, alternating |
| Velocity anomaly | Sliding 5 min, 1 min slide | `(wiki, page_id)` | Edit count exceeds per-page EWMA baseline by k sigma |
| Suspicious actor | Tumbling 10 min | `(wiki, user)` | Anonymous or new account + large byte deltas + many distinct pages + high historical revert rate |

**Build**
- [ ] `detect_edit_war.py`
- [ ] `detect_velocity.py` — needs a per-page baseline, which means more state. Bound it: only track pages with more than N edits in the trailing window, evict the long tail. Document the decision.
- [ ] `detect_actor.py`
- [ ] Composite score = weighted sum, thresholded
- [ ] Write to `wiki.alerts` (Kafka) and `gold.scored_edits` (Iceberg)
- [ ] Thresholds and weights in a config file, changeable without redeploy

**Gold schema**
- `gold.scored_edits`: rev_id, detector scores, composite score, alert flag, scored_ts
- `gold.contested_pages`: wiki, page_id, window, revert_count, distinct_actors, war_score
- `gold.actor_reputation`: wiki, user, window, edits, reverted_count, revert_rate

---

## Acceptance criteria

- [ ] All three detectors emit on a 1 hour live run
- [ ] Alert rate is sane (single-digit per minute, not thousands)
- [ ] Config-driven thresholds, changeable without redeploy
- [ ] Can query `gold.scored_edits` and `gold.contested_pages` directly (DuckDB is enough — no API/dashboard required yet)

---

## Definition of done for Phase 4 (= demoable v1)

- [ ] All three detectors running against live silver stream
- [ ] Gold tables populated and queryable
- [ ] Sample of real alerts captured (screenshot or exported rows) — page, detector, score, timestamp
- [ ] Short ADR in `docs/decisions/` on threshold choices and the velocity-detector state bound

**What's deliberately out of scope for this 4-phase starter set** (pick up once this is working):
- Precision/recall/lead-time evaluation against delayed labels
- FastAPI serving layer + dashboard
- Grafana/Prometheus panels beyond the raw counters already in Phase 1/3
- Load test (10x/50x/100x replay) and cloud deployment

See `plan.md` §8 (Phase 5–6) for those once the core pipeline above is solid.
