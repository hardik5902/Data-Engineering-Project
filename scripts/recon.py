"""Phase 0 reconnaissance: dump raw Wikimedia EventStreams events and report what's
actually in them. Run this before writing any pipeline code — see docs/phase-1-recon-and-producer.md.

Usage:
    uv run scripts/recon.py
    uv run scripts/recon.py --target-events 2000 --max-seconds 180
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests
from sseclient import SSEClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from producer.canary import is_canary  # noqa: E402
from producer.config import user_agent  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange,mediawiki.revision-tags-change"

CONTENT_HASH_KEYS = {"sha1", "rev_sha1", "img_sha1"}
REVERT_TAG_MARKERS = ("revert", "undo", "rollback")


def percentile(sorted_vals: list[float], p: float) -> float | None:
    if not sorted_vals:
        return None
    k = (len(sorted_vals) - 1) * p
    f, c = math.floor(k), math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    return sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f)


def flatten_keys(d: dict, prefix: str = "", depth: int = 2) -> set[str]:
    keys = set()
    for k, v in d.items():
        path = f"{prefix}.{k}" if prefix else k
        keys.add(path)
        if depth > 0 and isinstance(v, dict):
            keys |= flatten_keys(v, path, depth - 1)
    return keys


class StreamStats:
    def __init__(self) -> None:
        self.count = 0
        self.wiki_counts: Counter[str] = Counter()
        self.field_presence: Counter[str] = Counter()
        self.tag_values: Counter[str] = Counter()
        self.revert_like_tag_events = 0
        self.content_hash_events = 0
        self.lag_ms: list[float] = []

    def observe(self, event: dict, ingest_ts: float) -> None:
        self.count += 1
        wiki = event.get("wiki") or event.get("database") or "<unknown>"
        self.wiki_counts[wiki] += 1

        for key in flatten_keys(event):
            self.field_presence[key] += 1

        tags = event.get("tags")
        if isinstance(tags, list):
            for t in tags:
                self.tag_values[t] += 1
            if any(marker in t.lower() for t in tags for marker in REVERT_TAG_MARKERS):
                self.revert_like_tag_events += 1

        if any(k in event for k in CONTENT_HASH_KEYS):
            self.content_hash_events += 1

        meta_dt = event.get("meta", {}).get("dt")
        if meta_dt:
            try:
                event_ts = datetime.fromisoformat(meta_dt.replace("Z", "+00:00"))
                lag = (ingest_ts - event_ts.timestamp()) * 1000
                self.lag_ms.append(lag)
            except ValueError:
                pass

    def summary(self) -> dict:
        lag_sorted = sorted(self.lag_ms)
        return {
            "event_count": self.count,
            "top_wikis": self.wiki_counts.most_common(15),
            "field_presence_pct": {
                k: round(100 * v / self.count, 1) for k, v in self.field_presence.most_common()
            } if self.count else {},
            "distinct_tags_observed": self.tag_values.most_common(20),
            "revert_like_tag_events": self.revert_like_tag_events,
            "content_hash_field_events": self.content_hash_events,
            "ingest_lag_ms": {
                "p50": percentile(lag_sorted, 0.50),
                "p90": percentile(lag_sorted, 0.90),
                "p99": percentile(lag_sorted, 0.99),
                "min": lag_sorted[0] if lag_sorted else None,
                "max": lag_sorted[-1] if lag_sorted else None,
            },
        }


def run(args: argparse.Namespace) -> dict:
    ua = user_agent(strict=False)
    if "no-contact-set" in ua:
        print(
            "WARNING: no contact info set (WIKISTREAM_CONTACT_URL / _EMAIL). "
            "Fine for a short recon run, but set it before the long-running producer.",
            file=sys.stderr,
        )

    stream_url = args.stream_url or DEFAULT_STREAM_URL
    print(f"Connecting to {stream_url}")
    print(f"User-Agent: {ua}")

    sample_out = REPO_ROOT / args.sample_out
    sample_out.parent.mkdir(parents=True, exist_ok=True)

    per_stream: dict[str, StreamStats] = defaultdict(StreamStats)
    canary_count = 0
    parse_errors = 0
    non_canary_total = 0
    start = time.monotonic()

    response = requests.get(stream_url, stream=True, headers={"User-Agent": ua})
    response.raise_for_status()
    client = SSEClient(response)

    with sample_out.open("w", encoding="utf-8") as sink:
        try:
            for sse_event in client.events():
                if not sse_event.data:
                    continue
                ingest_ts = time.time()
                try:
                    payload = json.loads(sse_event.data)
                except json.JSONDecodeError:
                    parse_errors += 1
                    continue

                if is_canary(payload):
                    canary_count += 1
                    continue

                stream_name = payload.get("meta", {}).get("stream", "<unknown>")
                per_stream[stream_name].observe(payload, ingest_ts)
                non_canary_total += 1

                sink.write(json.dumps({"ingest_ts": ingest_ts, "event": payload}) + "\n")

                elapsed = time.monotonic() - start
                if non_canary_total >= args.target_events or elapsed >= args.max_seconds:
                    break
        except KeyboardInterrupt:
            print("\nInterrupted, summarizing what was collected so far.", file=sys.stderr)

    elapsed = time.monotonic() - start
    result = {
        "collected_at": datetime.now(timezone.utc).isoformat(),
        "stream_url": stream_url,
        "elapsed_seconds": round(elapsed, 1),
        "non_canary_events": non_canary_total,
        "events_per_sec": round(non_canary_total / elapsed, 2) if elapsed > 0 else 0,
        "canary_events": canary_count,
        "json_parse_errors": parse_errors,
        "streams": {name: stats.summary() for name, stats in per_stream.items()},
    }
    return result


def render_field_inventory_md(result: dict) -> str:
    streams = result["streams"]
    rc = streams.get("mediawiki.recentchange", {})
    tags = streams.get("mediawiki.revision-tags-change", {})

    def top_wiki_share(stats: dict, wiki: str) -> str:
        total = stats.get("event_count", 0)
        if not total:
            return "n/a"
        count = dict(stats.get("top_wikis", [])).get(wiki, 0)
        return f"{count}/{total} ({100*count/total:.1f}%)"

    lines = [
        "# Field Inventory — Phase 0 Recon",
        "",
        f"Generated by `scripts/recon.py` on {result['collected_at']}.",
        f"Source: `{result['stream_url']}`",
        "",
        "## Volume",
        "",
        f"- Collected {result['non_canary_events']} non-canary events "
        f"in {result['elapsed_seconds']}s (~{result['events_per_sec']} events/sec combined)",
        f"- Canary events seen: {result['canary_events']}",
        f"- JSON parse errors: {result['json_parse_errors']}",
        "",
        "## Wiki share (mediawiki.recentchange)",
        "",
        f"- wikidatawiki: {top_wiki_share(rc, 'wikidatawiki')}",
        f"- commonswiki: {top_wiki_share(rc, 'commonswiki')}",
        f"- enwiki: {top_wiki_share(rc, 'enwiki')}",
        "",
        "Top wikis observed:",
        "",
        "| Wiki | Count |",
        "|---|---|",
    ]
    for wiki, count in rc.get("top_wikis", [])[:10]:
        lines.append(f"| {wiki} | {count} |")

    lines += [
        "",
        "## Field presence — mediawiki.recentchange",
        "",
        "Fields present in `recentchange`, with % of events that had the field non-missing "
        "(depth-2 flattened, dotted paths for nested objects):",
        "",
        "| Field | Presence |",
        "|---|---|",
    ]
    for field, pct in rc.get("field_presence_pct", {}).items():
        lines.append(f"| `{field}` | {pct}% |")

    lines += [
        "",
        "## Field presence — mediawiki.revision-tags-change",
        "",
        "| Field | Presence |",
        "|---|---|",
    ]
    for field, pct in tags.get("field_presence_pct", {}).items():
        lines.append(f"| `{field}` | {pct}% |")

    lines += [
        "",
        "## Tags / revert signal",
        "",
        f"- Does `recentchange` carry a `tags` field directly? "
        f"{'YES' if 'tags' in rc.get('field_presence_pct', {}) else 'NO — tags only observed on revision-tags-change'}",
        f"- Distinct tag values observed on revision-tags-change (top 20): "
        f"{', '.join(t for t, _ in tags.get('distinct_tags_observed', [])) or '(none observed in this sample)'}",
        f"- Events on revision-tags-change with a revert/undo/rollback-like tag: "
        f"{tags.get('revert_like_tag_events', 0)} / {tags.get('event_count', 0)}",
        "",
        "## Content hash",
        "",
        f"- recentchange events with a content-hash field ({', '.join(CONTENT_HASH_KEYS)}): "
        f"{rc.get('content_hash_field_events', 0)} / {rc.get('event_count', 0)}",
        f"- revision-tags-change events with a content-hash field: "
        f"{tags.get('content_hash_field_events', 0)} / {tags.get('event_count', 0)}",
        "",
        "## Page identifier",
        "",
        f"- `recentchange` has `page_id`: "
        f"{'YES' if 'page_id' in rc.get('field_presence_pct', {}) else 'NO — only `title` + `namespace` + `wiki` identify the page'}",
        f"- `revision-tags-change` has `page_id`: "
        f"{'YES' if 'page_id' in tags.get('field_presence_pct', {}) else 'NO'}",
        "- Consequence: the two raw topics can't share a uniform `hash(wiki, page_id)` partition key. "
        "`recentchange.raw` keys on `hash(wiki, title)`; `revision_tags.raw` keys on `hash(wiki, page_id)`. "
        "See docs/decisions/0001-partition-key.md.",
        "",
        "## Canary events",
        "",
        f"- {result['canary_events']} canary events observed. Identified by `meta.domain == \"canary\"`. "
        "Canary payloads carry only `$schema` and `meta` — no other fields.",
        "",
        "## Ingest lag (ms) — event_ts (`meta.dt`) to local receipt time",
        "",
        "| Stream | p50 | p90 | p99 | min | max |",
        "|---|---|---|---|---|---|",
    ]
    for name, stats in streams.items():
        lag = stats.get("ingest_lag_ms", {})
        fmt = lambda v: f"{v:.0f}" if v is not None else "n/a"
        lines.append(
            f"| {name} | {fmt(lag.get('p50'))} | {fmt(lag.get('p90'))} | "
            f"{fmt(lag.get('p99'))} | {fmt(lag.get('min'))} | {fmt(lag.get('max'))} |"
        )

    lines += [
        "",
        "---",
        "",
        "_This file is generated. Re-run `uv run scripts/recon.py` to refresh it, or edit by hand "
        "and remove this note once you've annotated it with judgment calls._",
    ]
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-events", type=int, default=2000)
    parser.add_argument("--max-seconds", type=int, default=180)
    parser.add_argument("--stream-url", default=None)
    parser.add_argument("--sample-out", default="data/sample_events.jsonl")
    parser.add_argument("--stats-out", default="docs/field_inventory_stats.json")
    parser.add_argument("--md-out", default="docs/field_inventory.md")
    args = parser.parse_args()

    result = run(args)

    stats_path = REPO_ROOT / args.stats_out
    stats_path.parent.mkdir(parents=True, exist_ok=True)
    stats_path.write_text(json.dumps(result, indent=2), encoding="utf-8")

    md_path = REPO_ROOT / args.md_out
    md_path.write_text(render_field_inventory_md(result), encoding="utf-8")

    print(f"\nCollected {result['non_canary_events']} events "
          f"({result['canary_events']} canary) in {result['elapsed_seconds']}s")
    print(f"Wrote stats: {stats_path}")
    print(f"Wrote field inventory: {md_path}")


if __name__ == "__main__":
    main()
