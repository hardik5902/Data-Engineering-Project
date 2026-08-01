from __future__ import annotations

import json
import logging
import signal
import time
from pathlib import Path

from producer import metrics
from producer.canary import is_canary
from producer.config import (
    RECENTCHANGE_STREAM_NAME,
    REVISION_TAGS_STREAM_NAME,
    Config,
    user_agent,
)
from producer.kafka_sink import KafkaSink
from producer.stream_client import StreamClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("producer.main")

STREAM_TO_TOPIC_ATTR = {
    RECENTCHANGE_STREAM_NAME: "topic_recentchange",
    REVISION_TAGS_STREAM_NAME: "topic_revision_tags",
}


def partition_key(payload: dict) -> bytes:
    """hash(wiki, page_id) where page_id exists (revision-tags-change), else
    hash(wiki, title) (recentchange, which carries no page_id — see
    docs/decisions/0001-partition-key.md). Either way this co-locates a page's
    events on one partition, which is what per-article ordering needs downstream.
    """
    wiki = payload.get("wiki") or payload.get("database") or "unknown"
    page_id = payload.get("page_id")
    identifier = str(page_id) if page_id is not None else (payload.get("title") or payload.get("page_title") or "")
    return f"{wiki}:{identifier}".encode("utf-8")


def build_handlers(config: Config, sink: KafkaSink):
    def on_event(payload: dict, ingest_ts: float, raw: str) -> None:
        stream = payload.get("meta", {}).get("stream", "unknown")

        if is_canary(payload):
            metrics.canary_total.labels(stream=stream).inc()
            return

        metrics.received_total.labels(stream=stream).inc()

        meta_dt = payload.get("meta", {}).get("dt")
        if meta_dt:
            try:
                from datetime import datetime

                event_ts = datetime.fromisoformat(meta_dt.replace("Z", "+00:00"))
                metrics.ingest_lag_ms.observe((ingest_ts - event_ts.timestamp()) * 1000)
            except ValueError:
                pass

        topic_attr = STREAM_TO_TOPIC_ATTR.get(stream)
        if topic_attr is None:
            sink.send_to_dlq("unknown", raw, reason_code="unrecognized_stream", detail=f"meta.stream={stream}")
            return

        topic = getattr(config, topic_attr)
        envelope = json.dumps({"ingest_ts": ingest_ts, "payload": payload}).encode("utf-8")
        try:
            sink.send(topic, key=partition_key(payload), value=envelope)
        except Exception as exc:  # noqa: BLE001 — a bad event must go to the DLQ, not crash the producer
            logger.exception("Failed to publish event to %s", topic)
            sink.send_to_dlq(topic, raw, reason_code="publish_error", detail=str(exc))

    def on_parse_error(raw: str, exc: Exception) -> None:
        sink.send_to_dlq("unknown", raw, reason_code="parse_error", detail=str(exc))

    return on_event, on_parse_error


def main() -> None:
    config = Config.from_env()
    ua = user_agent(strict=True)
    logger.info("Starting producer. User-Agent: %s", ua)
    logger.info("Stream: %s", config.stream_url)
    logger.info("Kafka: %s", config.kafka_bootstrap_servers)

    metrics.start_metrics_server(config.metrics_port)
    logger.info("Metrics on :%d/metrics", config.metrics_port)

    sink = KafkaSink(config.kafka_bootstrap_servers, config.topic_dlq)
    on_event, on_parse_error = build_handlers(config, sink)

    client = StreamClient(
        url=config.stream_url,
        user_agent=ua,
        checkpoint_path=Path(config.checkpoint_path),
        on_event=on_event,
        on_parse_error=on_parse_error,
        flush_before_checkpoint=sink.flush,
    )

    def _shutdown(signum, _frame):
        logger.info("Received signal %s, shutting down gracefully", signum)
        client.stop()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    try:
        client.run()
    finally:
        sink.flush()
        logger.info("Producer stopped")


if __name__ == "__main__":
    main()
