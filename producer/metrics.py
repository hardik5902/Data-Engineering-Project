from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram, start_http_server

received_total = Counter(
    "wikistream_events_received_total", "Non-canary events received from the SSE stream", ["stream"]
)
published_total = Counter(
    "wikistream_events_published_total", "Events successfully published to Kafka", ["topic"]
)
dlq_total = Counter(
    "wikistream_events_dlq_total", "Events routed to the dead-letter topic", ["reason"]
)
canary_total = Counter(
    "wikistream_canary_events_total", "Canary liveness events observed", ["stream"]
)
reconnects_total = Counter(
    "wikistream_reconnects_total", "Times the SSE connection was (re)established"
)
ingest_lag_ms = Histogram(
    "wikistream_ingest_lag_ms",
    "Milliseconds between event_ts (meta.dt) and local receipt",
    buckets=(50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000),
)
checkpoint_last_saved_ts = Gauge(
    "wikistream_checkpoint_last_saved_timestamp", "Unix timestamp the checkpoint was last persisted"
)


def start_metrics_server(port: int) -> None:
    start_http_server(port)
