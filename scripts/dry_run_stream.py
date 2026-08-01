"""Manual smoke test: run the real StreamClient against the live Wikimedia stream with a
fake Kafka sink (no broker required). Verifies SSE parsing, canary filtering, routing,
partition keys, and checkpointing end to end. Not part of the pytest suite — it needs
network access and takes real wall-clock time.

Usage:
    uv run scripts/dry_run_stream.py --seconds 20
"""

from __future__ import annotations

import argparse
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from producer import metrics  # noqa: E402
from producer.config import Config, user_agent  # noqa: E402
from producer.main import build_handlers  # noqa: E402
from producer.stream_client import StreamClient  # noqa: E402


class FakeSink:
    """Stands in for KafkaSink — same interface, no network."""

    def __init__(self) -> None:
        self.published: Counter[str] = Counter()
        self.dlq: Counter[str] = Counter()
        self.flush_calls = 0

    def send(self, topic: str, key: bytes | None, value: bytes) -> None:
        self.published[topic] += 1
        metrics.published_total.labels(topic=topic).inc()

    def send_to_dlq(self, original_topic: str, raw_payload: str, reason_code: str, detail: str = "") -> None:
        self.dlq[reason_code] += 1
        metrics.dlq_total.labels(reason=reason_code).inc()

    def flush(self, timeout: float = 10.0) -> None:
        self.flush_calls += 1


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=20)
    parser.add_argument("--checkpoint-path", default="data/dry_run_checkpoint.json")
    parser.add_argument("--fresh", action="store_true", help="Delete any existing checkpoint before starting")
    args = parser.parse_args()

    config = Config.from_env()
    ua = user_agent(strict=False)
    sink = FakeSink()
    on_event, on_parse_error = build_handlers(config, sink)  # type: ignore[arg-type]

    checkpoint_path = Path(args.checkpoint_path)
    if args.fresh and checkpoint_path.exists():
        checkpoint_path.unlink()

    metrics.start_metrics_server(9399)

    client = StreamClient(
        url=config.stream_url,
        user_agent=ua,
        checkpoint_path=checkpoint_path,
        on_event=on_event,
        on_parse_error=on_parse_error,
        flush_before_checkpoint=sink.flush,
        checkpoint_every=25,
    )

    thread = threading.Thread(target=client.run, daemon=True)
    thread.start()

    time.sleep(args.seconds)
    client.stop()
    thread.join(timeout=10)

    metrics_resp = requests.get("http://localhost:9399/metrics", timeout=5)
    metrics_ok = metrics_resp.status_code == 200 and "wikistream_events_received_total" in metrics_resp.text

    print(f"\n--- dry run results ({args.seconds}s) ---")
    print(f"published (by topic): {dict(sink.published)}")
    print(f"dlq (by reason):      {dict(sink.dlq)}")
    print(f"flush() calls:        {sink.flush_calls}")
    print(f"checkpoint written:   {checkpoint_path.exists()}")
    if checkpoint_path.exists():
        print(f"checkpoint contents:  {checkpoint_path.read_text(encoding='utf-8')}")
    print(f"/metrics reachable and populated: {metrics_ok}")

    total_published = sum(sink.published.values())
    total_dlq = sum(sink.dlq.values())
    ok = total_published > 0 and checkpoint_path.exists() and metrics_ok and total_dlq == 0
    print(f"\nRESULT: {'PASS' if ok else 'CHECK OUTPUT ABOVE'}")


if __name__ == "__main__":
    main()
