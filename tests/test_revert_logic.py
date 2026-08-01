"""Unit tests for spark/revert_logic.py — the pure-Python revert-linking core.
No PySpark/JVM needed since the module has zero framework dependency.

Test data is grounded in real tag/comment text pulled from local.silver.revision_tags
during Phase 3 development (see spark/revert_logic.py's module docstring and
docs/experiments/phase-3-revert-linker.md), not invented examples.
"""

from spark.revert_logic import RevisionEvent, detect_reverts, update_buffer


def ev(rev_id, parent=None, ts=1000.0, source="edit", tags=None, sha1=None, comment=None):
    return RevisionEvent(rev_id=rev_id, parent_rev_id=parent, event_ts=ts, source=source, tags=tags, sha1=sha1, comment=comment)


# --- Signal 1: action tags (mw-undo / mw-rollback / mw-manual-revert) ---

def test_action_tag_with_sibling_match():
    buffer = [ev(1, parent=None, ts=100), ev(2, parent=1, ts=200)]  # rev 2: the vandalism
    new = ev(3, parent=1, ts=300, tags=["mw-undo"])  # rev 3: reverts back to rev 1's content
    edges = detect_reverts(buffer, new)
    assert len(edges) == 1
    assert edges[0].target_rev_id == 2
    assert edges[0].revert_rev_id == 3
    assert edges[0].method == "tag_parent_match"
    assert edges[0].confidence == "high"


def test_action_tag_no_sibling_falls_back_to_immediate_prior():
    buffer = [ev(1, parent=None, ts=100), ev(2, parent=1, ts=200)]
    new = ev(3, parent=99, ts=300, tags=["mw-rollback"])  # parent not in buffer at all
    edges = detect_reverts(buffer, new)
    assert len(edges) == 1
    assert edges[0].target_rev_id == 2  # last buffer entry
    assert edges[0].method == "tag_immediate_prior"
    assert edges[0].confidence == "medium"


def test_action_tag_empty_buffer_produces_no_edge():
    new = ev(3, parent=1, ts=300, tags=["mw-manual-revert"])
    assert detect_reverts([], new) == []


def test_a_revision_cannot_be_its_own_revert_target():
    # Real bug, real data: a revision generates events on both silver.edits (as
    # source="edit") and silver.revision_tags (as source="tag") — the same rev_id
    # legitimately appears twice in the buffer. Confirmed on a live run: rev 91771421
    # on enwiktionary produced a revert_edges row with target_rev_id == revert_rev_id,
    # traced to the tag_immediate_prior fallback landing on this revision's own
    # earlier buffer entry because it was buffer[-1] at the time.
    buffer = [ev(1, parent=None, ts=100), ev(42, parent=1, ts=200, source="edit")]
    new = ev(42, parent=1, ts=200, source="tag", tags=["mw-manual-revert"])  # same rev_id, tag-sourced event
    edges = detect_reverts(buffer, new)
    assert all(e.target_rev_id != e.revert_rev_id for e in edges)
    # falls through to the next-most-recent *other* entry instead
    assert edges[0].target_rev_id == 1
    assert edges[0].method == "tag_immediate_prior"


# --- Signal 1b: victim tag (mw-reverted) — different semantics from action tags ---

def test_victim_tag_matched_to_reverter_in_buffer():
    buffer = [ev(1, parent=None, ts=100), ev(3, parent=1, ts=300, tags=["mw-undo"])]  # the reverter already seen
    new = ev(2, parent=1, ts=200, tags=["mw-reverted"])  # arriving late: rev 2 tagged as having been reverted
    edges = detect_reverts(buffer, new)
    assert len(edges) == 1
    assert edges[0].target_rev_id == 2  # new_event itself is the victim
    assert edges[0].revert_rev_id == 3  # found via sibling match
    assert edges[0].method == "tag_reverted_flag_matched"


def test_victim_tag_unmatched_still_labels_target():
    buffer = [ev(1, parent=None, ts=100)]
    new = ev(2, parent=1, ts=200, tags=["mw-reverted"])  # reverter never seen (outside window, or not on this stream)
    edges = detect_reverts(buffer, new)
    assert len(edges) == 1
    assert edges[0].target_rev_id == 2
    assert edges[0].revert_rev_id is None
    assert edges[0].method == "tag_reverted_flag_unmatched"


def test_ordinary_comment_with_victim_tag_is_not_treated_as_a_revert_action():
    # Real example: rev 1367194625, tags=[..., "mw-reverted"], comment="Fixed typo..."
    # This is an ordinary edit that later got reverted — must not be misread as an
    # undo/rollback action itself.
    new = ev(5, parent=4, ts=500, tags=["mobile edit", "mw-reverted"], comment="Fixed typo. Incorrect information.")
    edges = detect_reverts([ev(4, parent=None, ts=400)], new)
    assert all(e.method != "tag_parent_match" for e in edges)
    assert any(e.method.startswith("tag_reverted_flag") for e in edges)


# --- Signal 2: edit summary pattern ---

def test_undo_summary_extracts_target_from_real_enwiki_text():
    # Real text: "Undid revision [[Special:Diff/1367154941|1367154941]] by [[Special:Contributions/CooperWik|CooperWik]] (talk) This word is not needed."
    comment = "Undid revision [[Special:Diff/1367154941|1367154941]] by [[Special:Contributions/CooperWik|CooperWik]] (talk)"
    new = ev(1367195989, parent=1367154941, ts=1000, comment=comment)
    edges = detect_reverts([], new)
    assert len(edges) == 1
    assert edges[0].target_rev_id == 1367154941
    assert edges[0].method == "edit_summary_undo"
    assert edges[0].confidence == "high"


def test_undo_summary_is_case_insensitive():
    new = ev(2, comment="UNDID REVISION 42 by someone", ts=1000)
    edges = detect_reverts([], new)
    assert edges[0].target_rev_id == 42


def test_summary_past_tense_required_not_imperative():
    # plan.md assumed "Undo revision N by User" (imperative) — real text is "Undid" (past tense).
    # An imperative-only regex would miss every real enwiki undo summary.
    new = ev(2, comment="Undo revision 42 by someone", ts=1000)  # NOT real MediaWiki phrasing
    edges = detect_reverts([], new)
    assert edges == []  # correctly does not match — this documents why the phrasing matters


def test_rollback_summary_falls_back_to_immediate_prior():
    buffer = [ev(1, ts=100)]
    new = ev(2, comment="Reverted edits by 1.2.3.4 (talk) to last revision by Someone", ts=200)
    edges = detect_reverts(buffer, new)
    assert len(edges) == 1
    assert edges[0].target_rev_id == 1
    assert edges[0].method == "edit_summary_rollback"
    assert edges[0].confidence == "medium"


def test_non_english_summary_is_not_matched_by_design():
    # Real zh-wiki text: "回退到...做出的修訂版本93723614" — confirms plan.md's ranking of
    # summary-matching as the weakest signal is about *coverage*, not precision.
    new = ev(2, comment="回退到由某人做出的修訂版本93723614", ts=1000)
    edges = detect_reverts([], new)
    assert edges == []


def test_no_false_positive_on_ordinary_comment():
    new = ev(2, comment="Fixed a typo in the infobox", ts=1000)
    assert detect_reverts([ev(1, ts=100)], new) == []


# --- Signal 3: content hash identity ---

def test_content_hash_match_non_adjacent():
    buffer = [ev(1, ts=100, sha1="AAA"), ev(2, ts=200, sha1="BBB")]  # rev 2: vandalism, changes the hash
    new = ev(3, ts=300, sha1="AAA")  # rev 3: content matches rev 1 again
    edges = detect_reverts(buffer, new)
    assert len(edges) == 1
    assert edges[0].target_rev_id == 2
    assert edges[0].method == "content_hash_match"


def test_content_hash_no_match_when_unchanged():
    # sha1 matching the *immediately preceding* entry means nothing changed — not a revert.
    buffer = [ev(1, ts=100, sha1="AAA")]
    new = ev(2, ts=200, sha1="AAA")
    assert detect_reverts(buffer, new) == []


def test_missing_sha1_does_not_crash():
    buffer = [ev(1, ts=100, sha1=None)]
    new = ev(2, ts=200, sha1=None)
    assert detect_reverts(buffer, new) == []


# --- Multiple signals agreeing / deduping ---

def test_tag_and_summary_both_fire_as_independent_edges():
    buffer = [ev(1, parent=None, ts=100), ev(2, parent=1, ts=200)]
    comment = "Undid revision [[Special:Diff/2|2]] by Someone"
    new = ev(3, parent=1, ts=300, tags=["mw-undo"], comment=comment)
    edges = detect_reverts(buffer, new)
    methods = {e.method for e in edges}
    assert "tag_parent_match" in methods
    assert "edit_summary_undo" in methods
    assert all(e.target_rev_id == 2 for e in edges)  # both signals agree on the same target


def test_no_duplicate_target_method_pairs_even_with_many_signals_firing():
    # Each signal category currently produces at most one edge per call, so exact
    # (target, method) duplicates can't actually arise from today's logic — this pins
    # down the invariant as a regression guard for if that ever changes (e.g. a future
    # signal reusing an existing method name).
    #
    # rev 3 here carries both an ACTION tag (it reverts rev 2) and, contrived for the
    # stress test, a VICTIM tag with no later reverter buffered yet — both fire
    # independently without colliding.
    buffer = [ev(1, parent=None, ts=100, sha1="AAA"), ev(2, parent=1, ts=200, sha1="BBB")]
    comment = "Undid revision [[Special:Diff/2|2]] by Someone"
    new = ev(3, parent=1, ts=300, tags=["mw-undo", "mw-reverted"], comment=comment, sha1="AAA")
    edges = detect_reverts(buffer, new)
    keys = [(e.target_rev_id, e.method) for e in edges]
    assert len(keys) == len(set(keys))
    methods = {e.method for e in edges}
    assert methods == {"tag_parent_match", "tag_reverted_flag_unmatched", "edit_summary_undo", "content_hash_match"}


# --- update_buffer: TTL and K-cap ---

def test_buffer_evicts_entries_older_than_ttl():
    old = ev(1, ts=0)
    buffer = update_buffer([], old)
    new = ev(2, ts=6 * 60 * 60 + 1)  # just past the 6h TTL relative to `old`
    buffer = update_buffer(buffer, new)
    assert [e.rev_id for e in buffer] == [2]


def test_buffer_keeps_entries_within_ttl():
    buffer = update_buffer([], ev(1, ts=0))
    buffer = update_buffer(buffer, ev(2, ts=6 * 60 * 60 - 1))
    assert [e.rev_id for e in buffer] == [1, 2]


def test_buffer_caps_at_max_size():
    buffer = []
    for i in range(30):
        buffer = update_buffer(buffer, ev(i, ts=float(i)))
    assert len(buffer) == 20
    assert [e.rev_id for e in buffer] == list(range(10, 30))  # oldest 10 trimmed


def test_buffer_preserves_arrival_order():
    buffer = []
    for i in [5, 3, 8]:
        buffer = update_buffer(buffer, ev(i, ts=float(i)))
    assert [e.rev_id for e in buffer] == [5, 3, 8]
