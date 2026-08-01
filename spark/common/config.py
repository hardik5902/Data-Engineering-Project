from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_WAREHOUSE = str(Path.home() / "wikistream-spark" / "warehouse")
DEFAULT_CHECKPOINT_ROOT = str(Path.home() / "wikistream-spark" / "checkpoints")

# Late-arrival tolerance for silver's watermark. Wikimedia's own ingest lag is usually
# under 2s (see docs/field_inventory.md), but this bounds state against genuine outage
# scenarios (a producer restart gap, a Kafka hiccup) rather than steady-state lag.
LATE_ARRIVAL_TOLERANCE = "2 hours"


@dataclass(frozen=True)
class SparkConfig:
    kafka_bootstrap_servers: str
    topic_recentchange: str
    topic_revision_tags: str
    warehouse_path: str
    checkpoint_root: str
    spark_master: str
    late_arrival_tolerance: str

    @classmethod
    def from_env(cls) -> "SparkConfig":
        return cls(
            kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic_recentchange=os.environ.get("KAFKA_TOPIC_RECENTCHANGE", "wiki.recentchange.raw"),
            topic_revision_tags=os.environ.get("KAFKA_TOPIC_REVISION_TAGS", "wiki.revision_tags.raw"),
            warehouse_path=os.environ.get("ICEBERG_WAREHOUSE_PATH", DEFAULT_WAREHOUSE),
            checkpoint_root=os.environ.get("SPARK_CHECKPOINT_ROOT", DEFAULT_CHECKPOINT_ROOT),
            spark_master=os.environ.get("SPARK_MASTER", "local[2]"),
            late_arrival_tolerance=os.environ.get("LATE_ARRIVAL_TOLERANCE", LATE_ARRIVAL_TOLERANCE),
        )

    def checkpoint_path(self, stream_name: str) -> str:
        return f"{self.checkpoint_root}/{stream_name}"
