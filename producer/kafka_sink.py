from __future__ import annotations

import json
import logging
import time
from typing import Optional

from confluent_kafka import KafkaException, Producer

from producer import metrics

logger = logging.getLogger(__name__)


class KafkaSink:
    def __init__(self, bootstrap_servers: str, dlq_topic: str) -> None:
        self.dlq_topic = dlq_topic
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "enable.idempotence": True,
                "acks": "all",
            }
        )

    def send(self, topic: str, key: Optional[bytes], value: bytes) -> None:
        try:
            self.producer.produce(topic, key=key, value=value, callback=self._delivery_cb)
        except BufferError:
            # Local queue full — apply backpressure by polling until there's room, then retry once.
            self.producer.poll(1.0)
            self.producer.produce(topic, key=key, value=value, callback=self._delivery_cb)
        self.producer.poll(0)

    def send_to_dlq(self, original_topic: str, raw_payload: str, reason_code: str, detail: str = "") -> None:
        """`reason_code` must stay a small fixed set — it's a Prometheus label. Free-form
        detail (exception text etc.) goes in the envelope, not the metric.
        """
        envelope = json.dumps(
            {
                "original_topic": original_topic,
                "reason_code": reason_code,
                "detail": detail,
                "raw": raw_payload,
                "dlq_ts": time.time(),
            }
        )
        try:
            self.send(self.dlq_topic, key=None, value=envelope.encode("utf-8"))
        except KafkaException:
            logger.exception("Failed to publish to DLQ — this event is lost: %s", reason_code)
        metrics.dlq_total.labels(reason=reason_code).inc()

    def _delivery_cb(self, err, msg) -> None:
        if err is not None:
            logger.error("Delivery failed for topic=%s: %s", msg.topic() if msg else "?", err)
        else:
            metrics.published_total.labels(topic=msg.topic()).inc()

    def flush(self, timeout: float = 10.0) -> None:
        self.producer.flush(timeout)
