"""Pure-Python revert-linking core — deliberately zero PySpark dependency, so it's fast
to unit test (no JVM) and independent of the Spark runtime. spark/revert_linker.py
wraps this for applyInPandasWithState.

Three signals, grounded in real tag/summary text pulled from local.silver.revision_tags
(see docs/experiments/phase-3-revert-linker.md) — not the assumed strings in plan.md:

1. Tags, split into two semantically different categories (confirmed by inspecting
   real tagged revisions, not assumed):
   - ACTION tags (mw-undo, mw-rollback, mw-manual-revert): this revision IS a revert.
     Real examples confirm all three fire on the reverting edit, e.g. rev 93731903
     tagged [mw-undo] with a reverting-style comment.
   - VICTIM tag (mw-reverted): applied retroactively to the revision that WAS
     reverted, not the revert itself. Confirmed by real samples — e.g. rev 1367194625,
     tags=[..., mw-reverted], comment="Fixed typo..." — an ordinary edit comment, not a
     revert action, tagged after the fact once something undid it.
2. Edit summary pattern. Real enwiki text is "Undid revision [[Special:Diff/N|N]] by
   User", not "Undo revision N by User" as commonly assumed — past tense, and the
   revision id is wrapped in wikilink markup. Confirmed real sample: rev 1367195989,
   comment="Undid revision [[Special:Diff/1367154941|1367154941]] by
   [[Special:Contributions/CooperWik|CooperWik]]...". Real zh-wiki sample in the same
   pull ("回退到...做出的修訂版本93723614") confirms this pattern is language-specific —
   an English-only regex silently misses non-English wikis. This is exactly why
   plan.md ranks summary matching as the weakest signal: not for being imprecise when
   it matches, but for being narrow in what it can match at all.
3. Content hash identity: a later revision's sha1 matches an earlier one already in the
   buffer. Note this substantially overlaps with mw-manual-revert, which is MediaWiki's
   own native implementation of the same idea — kept anyway because it doesn't depend
   on a tag ever having been assigned, so it still catches reverts that manual-revert
   detection missed or that never got a revision-tags-change event at all.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Optional

MAX_BUFFER_SIZE = 20
TTL_SECONDS = 6 * 60 * 60

ACTION_TAGS = {"mw-undo", "mw-rollback", "mw-manual-revert"}
VICTIM_TAG = "mw-reverted"

# "Undid revision" (past tense) then up to ~20 non-digit chars (covers markup like
# " [[Special:Diff/") before the id. Confirmed against real enwiki summary text.
UNDO_SUMMARY_RE = re.compile(r"undid revision\D{0,20}?(\d+)", re.IGNORECASE)
# Standard MediaWiki rollback summary text — documented convention, not directly
# confirmed in our sample (no rollback-summary row happened to be pulled), unlike the
# tag set and the undo-summary pattern above, which are.
ROLLBACK_SUMMARY_RE = re.compile(r"\breverted edits by\b", re.IGNORECASE)


@dataclass
class RevisionEvent:
    rev_id: int
    parent_rev_id: Optional[int]
    event_ts: float  # unix seconds
    source: str  # "edit" | "tag"
    tags: Optional[list] = None
    sha1: Optional[str] = None
    comment: Optional[str] = None


@dataclass
class RevertEdge:
    target_rev_id: int
    method: str
    confidence: str
    revert_ts: float
    revert_rev_id: Optional[int] = None


def _find_victim(buffer: list[RevisionEvent], reverter: RevisionEvent) -> Optional[RevisionEvent]:
    """A buffer entry sharing `reverter`'s parent — i.e. derived from the same base,
    which is what a revert/undo produces — restricted to entries that happened *before*
    the reverter, since a revert can't undo something that hasn't happened yet.
    Direction matters here because revision-tags-change and recentchange are
    independent streams that can deliver events out of relative timestamp order (see
    test_victim_tag_matched_to_reverter_in_buffer for the case this guards against).
    """
    matches = [
        e for e in buffer
        if e.parent_rev_id == reverter.parent_rev_id and e.rev_id != reverter.rev_id and e.event_ts <= reverter.event_ts
    ]
    return matches[-1] if matches else None


def _find_reverter(buffer: list[RevisionEvent], victim: RevisionEvent) -> Optional[RevisionEvent]:
    matches = [
        e for e in buffer
        if e.parent_rev_id == victim.parent_rev_id and e.rev_id != victim.rev_id and e.event_ts >= victim.event_ts
    ]
    return matches[-1] if matches else None


def detect_reverts(buffer: list[RevisionEvent], new_event: RevisionEvent) -> list[RevertEdge]:
    """Given the existing per-page buffer (oldest first) and a new incoming revision
    event, return zero or more revert edges this new event resolves. Pure function —
    does not mutate buffer. Multiple signals may independently fire for the same
    event; all are returned as separate, independently-sourced evidence.
    """
    edges: list[RevertEdge] = []

    # A single revision generates events on *both* silver.edits and
    # silver.revision_tags (an edit that also got tagged, which real data shows is
    # common — not an edge case), so its own rev_id routinely already sits in the
    # buffer by the time its second event arrives. Every signal below must not let a
    # revision match against itself — confirmed the hard way: a real run produced a
    # revert_edges row with target_rev_id == revert_rev_id (rev 91771421 on
    # enwiktionary), traced to the tag_immediate_prior fallback picking up this same
    # revision's own earlier buffer entry.
    other = [e for e in buffer if e.rev_id != new_event.rev_id]

    if new_event.tags:
        tagset = set(new_event.tags)

        if tagset & ACTION_TAGS:
            victim = _find_victim(other, new_event)
            if victim is not None:
                edges.append(RevertEdge(victim.rev_id, "tag_parent_match", "high", new_event.event_ts, new_event.rev_id))
            elif other:
                edges.append(RevertEdge(other[-1].rev_id, "tag_immediate_prior", "medium", new_event.event_ts, new_event.rev_id))

        if VICTIM_TAG in tagset:
            # This revision IS the target. The reverter (if findable) is a later
            # buffer entry sharing this revision's parent.
            reverter = _find_reverter(other, new_event)
            if reverter is not None:
                edges.append(RevertEdge(new_event.rev_id, "tag_reverted_flag_matched", "high", new_event.event_ts, reverter.rev_id))
            else:
                edges.append(RevertEdge(new_event.rev_id, "tag_reverted_flag_unmatched", "high", new_event.event_ts, None))

    if new_event.comment:
        m = UNDO_SUMMARY_RE.search(new_event.comment)
        if m:
            edges.append(RevertEdge(int(m.group(1)), "edit_summary_undo", "high", new_event.event_ts, new_event.rev_id))
        elif ROLLBACK_SUMMARY_RE.search(new_event.comment) and other:
            edges.append(RevertEdge(other[-1].rev_id, "edit_summary_rollback", "medium", new_event.event_ts, new_event.rev_id))

    if new_event.sha1:
        for i in range(len(other) - 1):  # exclude the immediately-prior entry — identical content there means no change happened
            if other[i].sha1 and other[i].sha1 == new_event.sha1:
                undone = other[i + 1]
                edges.append(RevertEdge(undone.rev_id, "content_hash_match", "high", new_event.event_ts, new_event.rev_id))
                break

    seen = set()
    deduped = []
    for e in edges:
        key = (e.target_rev_id, e.method)
        if key not in seen:
            seen.add(key)
            deduped.append(e)
    return deduped


def update_buffer(buffer: list[RevisionEvent], new_event: RevisionEvent) -> list[RevisionEvent]:
    """Append + evict. TTL evicts by age relative to the new event (not wall clock —
    keeps this pure and testable); the K-cap is a hard bound applied after TTL.
    """
    updated = buffer + [new_event]
    updated = [e for e in updated if new_event.event_ts - e.event_ts <= TTL_SECONDS]
    if len(updated) > MAX_BUFFER_SIZE:
        updated = updated[-MAX_BUFFER_SIZE:]
    return updated
