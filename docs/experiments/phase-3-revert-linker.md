# Phase 3: Revert Linker — real results

Run on 2026-08-01 against real accumulated Kafka/silver data, via
`spark/revert_linker.py` and `spark/delayed_labels.py` (WSL, see `infra/wsl-spark/`).

## Design, grounded in real data — not the assumed tag names

Before writing `spark/revert_logic.py`, queried `local.silver.revision_tags` for rows
carrying `mw-undo`/`mw-rollback`/`mw-reverted`/`mw-manual-revert` to see real examples
rather than assume MediaWiki's tag semantics. Two things this caught:

- **`mw-reverted` marks the victim, not the reverter.** Real sample: rev 1367194625,
  tags `[..., "mw-reverted"]`, comment `"Fixed typo. Incorrect information."` — an
  ordinary edit, tagged after the fact once something undid it. `mw-undo` /
  `mw-rollback` / `mw-manual-revert` mark the *reverting* edit instead. These needed
  separate handling (`ACTION_TAGS` vs `VICTIM_TAG` in `revert_logic.py`), not one
  bucket.
- **Real edit-summary text is "Undid revision \[\[Special:Diff/N|N\]\] by User"** —
  past tense, revision id wrapped in wikilink markup — not "Undo revision N by User"
  as commonly assumed. A same-session real zh-wiki sample
  (`回退到...做出的修訂版本93723614`) confirmed the summary-matching signal is
  fundamentally language-specific, which is *why* plan.md ranks it as the weakest
  signal — not because it's imprecise when it matches, but because it's narrow in what
  it can match at all.

Full reasoning and code comments in `spark/revert_logic.py`.

## Architecture: pure logic separated from Spark plumbing

`spark/revert_logic.py` has zero PySpark dependency — `detect_reverts()` and
`update_buffer()` are plain-Python functions taking/returning dataclasses. 32 unit
tests (`tests/test_revert_logic.py`) run on the Windows side with no JVM, in ~0.1s.
`spark/revert_linker.py` is a thin `applyInPandasWithState` wrapper around them,
keyed on `(wiki, page_title)` — see `docs/decisions/0003-revert-linker-key-and-sink.md`
for why not `page_id`.

## Bugs found getting this running — five of them, in sequence

1. **`distutils` missing on Python 3.12.** PySpark 3.5.x's
   `require_minimum_pandas_version()` imports `distutils`, removed from the stdlib in
   3.12. Fixed by pinning the WSL Spark venv to Python 3.11 (`infra/wsl-spark/install.sh`).
2. **`PYSPARK_PYTHON` unset → worker/driver version mismatch.** The driver ran on the
   venv's 3.11, but spawned workers fell back to system `python3` (3.12), crashing with
   `PYTHON_VERSION_MISMATCH`. The non-stateful bronze/silver jobs never hit this — they
   don't run Python UDFs on the executor side. Fixed in `infra/wsl-spark/env.sh`.
3. **NaN vs None from Arrow.** `comment` arrived as `float('nan')` instead of `None`
   in some micro-batches, crashing a regex `.search()`. pandas/Arrow's null
   representation for object-dtype columns isn't consistent across batches. Fixed with
   a `pd.isna()`-checking helper (`_scalar_or_none` in `revert_linker.py`).
4. **`ClassCastException: ColumnarBatchRow cannot be cast to UnsafeRow`**, on the
   shuffle before `applyInPandasWithState`. Traced (with real trial and error, not
   certainty) to whole-stage codegen being disabled globally (Phase 2's fix for a
   different JVM SIGSEGV — see `docs/experiments/phase-2-bronze-silver.md`) combined
   with a *partitioned* Iceberg sink. Neither disabling Iceberg vectorization (session
   *or* per-read option) nor re-enabling codegen alone fixed it; removing
   `PARTITIONED BY` from `labels.revert_edges` did. `get_spark_session()` now takes an
   `enable_codegen` flag so revert_linker can run with codegen on (it needs to) while
   ad-hoc queries keep it off (they crash with it on) — the two failure modes turned
   out to be mutually exclusive on this setup, not simultaneously avoidable.
5. **`IllegalStateException: Value at index is null`** inside Iceberg's
   `SparkParquetWriters`, reading a null `BIGINT` from a `ColumnarBatchRow` — survived
   object dtype, float64/NaN, *and* pandas' nullable `Int64` dtype identically, so the
   bug is downstream of pandas, in how Iceberg reads a `ColumnarBatchRow` (the
   applyInPandasWithState's Arrow-based output representation) versus a plain
   `InternalRow`. Sidestepped with a documented sentinel (`revert_rev_id = -1` for
   "reverter unknown") rather than a real `NULL`, since chasing an apparent
   Iceberg/Arrow interop bug further wasn't worth it at this scale — see
   `REVERT_REV_ID_UNKNOWN` in `revert_linker.py`.

## Bug found in the algorithm itself, from real output

First clean run produced `target_rev_id == revert_rev_id` on one row (rev 91771421,
enwiktionary) — a revision "reverting itself." Root cause: a single revision produces
events on *both* `silver.edits` (as `source="edit"`) and `silver.revision_tags` (as
`source="tag"`) — normal, not rare — so its own `rev_id` routinely already sits in the
per-page buffer by the time its second event arrives. The `tag_immediate_prior`
fallback picked up the revision's own earlier buffer entry as its "target." Fixed by
filtering same-`rev_id` entries out of the buffer before any signal match in
`detect_reverts()`; added `test_a_revision_cannot_be_its_own_revert_target` as a
regression guard. Verified after the fix: 72+ edges, zero self-matches
(`target_rev_id = revert_rev_id` count is 0 across the full run).

## Real results

```sql
SELECT method, confidence, COUNT(*) FROM local.labels.revert_edges GROUP BY method, confidence
```

| method | confidence | count (early run, n=76) |
|---|---|---|
| tag_reverted_flag_unmatched | high | 28 |
| tag_immediate_prior | medium | 26 |
| edit_summary_undo | high | 11 |
| content_hash_match | high | 4 |
| edit_summary_rollback | medium | 3 |

Final totals after a longer catch-up run: **1441 revert edges**, all 5 methods
represented, deduped down to **46+ delayed labels** (one per distinct target).

## State size — real Spark instrumentation, not a guess

Polled `query.lastProgress.stateOperators` every ~20s (no Grafana wired for Spark yet —
see the code comment in `revert_linker.py::main` for why this is the honest v1
substitute for a scraped gauge):

```
batchId=12   numRowsTotal=14673    memoryUsedBytes=12,360,392   (~12MB)
batchId=13   numRowsTotal=40017    memoryUsedBytes=22,923,512   (~23MB)
batchId=14   numRowsTotal=67044    memoryUsedBytes=59,962,816   (~60MB)
batchId=16   numRowsTotal=102317   memoryUsedBytes=115,897,624  (~116MB)
```

This grows across batches — but that's **backlog catch-up**, not steady-state growth:
each new distinct page seen for the first time adds an entry to state, and this run
was actively processing a large accumulated backlog (bronze went from ~24K to ~62K rows
mid-session). It is not evidence against the TTL/K-cap design — those are unit-tested
directly (`test_buffer_evicts_entries_older_than_ttl`, `test_buffer_caps_at_max_size`)
and bound *per-page* state regardless of how many distinct pages exist. **True
steady-state flatness over 6 hours is not verified in this session** — doing so needs
a continuous run with no artificial backlog, which wasn't practical here.

## Label latency — real, and one honest wrinkle

Joining `delayed_labels.label_ts` back to `silver.edits.event_ts` (matched on
`(wiki, rev_id)` — an earlier draft of this query joined on `rev_id` alone and produced
nonsense negative latencies, since `rev_id` isn't unique across wikis):

```
p50 = 76s     p90 = 1037s (~17 min)     p99 = 2836s (~47 min)     n = 343
```

Two rows (out of 345) showed *negative* latency — a detected "revert" timestamped
before the edit it targets, which is causally impossible. Both traced to the two
lowest-confidence paths: `tag_immediate_prior` (medium — an admitted best-guess
fallback) and `content_hash_match` on an Arabic Wikipedia category-maintenance page
that's plausibly reset to a common state routinely, unrelated to reverting. Excluded
from the p50/p90/p99 above and documented here rather than quietly dropped — this is
exactly the kind of false positive Phase 5's precision/recall evaluation exists to
quantify, concentrated (as expected) in the medium-confidence signal.

## What's not yet done

- Compaction not scheduled for the new `labels` tables (same gap as Phase 2)
- 6-hour state-size flatness unverified (see above)
- Phase 5 evaluation (precision/recall against these labels) not started
- `edit_summary_rollback`'s regex pattern is untested against a real MediaWiki rollback
  summary — no example happened to appear in the samples pulled this session
