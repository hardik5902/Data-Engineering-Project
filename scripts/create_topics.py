"""Create the Phase 1 Kafka topics with the partitioning from docs/decisions/0001-partition-key.md.

Usage:
    uv run scripts/create_topics.py
"""

from __future__ import annotations

import sys
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from producer.config import Config  # noqa: E402

DAY_MS = 24 * 60 * 60 * 1000

# name, partitions, retention_ms
TOPICS = [
    ("recentchange_topic", 24, 7 * DAY_MS),
    ("revision_tags_topic", 12, 7 * DAY_MS),
    ("dlq_topic", 1, 30 * DAY_MS),
]


def main() -> None:
    config = Config.from_env()
    topic_names = {
        "recentchange_topic": config.topic_recentchange,
        "revision_tags_topic": config.topic_revision_tags,
        "dlq_topic": config.topic_dlq,
    }

    admin = AdminClient({"bootstrap.servers": config.kafka_bootstrap_servers})
    existing = admin.list_topics(timeout=10).topics

    new_topics = []
    for key, partitions, retention_ms in TOPICS:
        name = topic_names[key]
        if name in existing:
            print(f"Skipping {name} — already exists")
            continue
        new_topics.append(
            NewTopic(name, num_partitions=partitions, replication_factor=1, config={"retention.ms": str(retention_ms)})
        )

    if not new_topics:
        print("Nothing to create.")
        return

    futures = admin.create_topics(new_topics)
    for name, future in futures.items():
        try:
            future.result()
            print(f"Created {name}")
        except Exception as exc:  # noqa: BLE001
            print(f"Failed to create {name}: {exc}")


if __name__ == "__main__":
    main()
