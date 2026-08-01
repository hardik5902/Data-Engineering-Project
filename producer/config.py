from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()

# Confirmed against the live stream (2026-08-01): "recentchange" resolves bare, but the
# tags stream needs the "mediawiki." prefix or the endpoint 400s with "Stream Not Found".
DEFAULT_STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange,mediawiki.revision-tags-change"

RECENTCHANGE_STREAM_NAME = "mediawiki.recentchange"
REVISION_TAGS_STREAM_NAME = "mediawiki.revision-tags-change"


def user_agent(*, strict: bool = True) -> str:
    """Wikimedia requires a descriptive User-Agent with contact info or it will rate-limit
    or block the connection. `strict=False` (used by the recon script) falls back to a
    placeholder with a warning instead of raising, so a first read doesn't require .env setup.
    """
    contact_url = os.environ.get("WIKISTREAM_CONTACT_URL", "").strip()
    contact_email = os.environ.get("WIKISTREAM_CONTACT_EMAIL", "").strip()
    contact = "; ".join(c for c in (contact_url, contact_email) if c)
    if not contact:
        if strict:
            raise RuntimeError(
                "Set WIKISTREAM_CONTACT_URL and/or WIKISTREAM_CONTACT_EMAIL (see .env.example). "
                "Wikimedia requires a descriptive User-Agent with contact info."
            )
        contact = "no-contact-set-see-.env.example"
    return f"wikistream/0.1 ({contact})"


@dataclass(frozen=True)
class Config:
    stream_url: str
    kafka_bootstrap_servers: str
    topic_recentchange: str
    topic_revision_tags: str
    topic_dlq: str
    checkpoint_path: str
    metrics_port: int

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            stream_url=os.environ.get("WIKISTREAM_STREAM_URL", DEFAULT_STREAM_URL),
            kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            topic_recentchange=os.environ.get("KAFKA_TOPIC_RECENTCHANGE", "wiki.recentchange.raw"),
            topic_revision_tags=os.environ.get("KAFKA_TOPIC_REVISION_TAGS", "wiki.revision_tags.raw"),
            topic_dlq=os.environ.get("KAFKA_TOPIC_DLQ", "wiki.dlq"),
            checkpoint_path=os.environ.get("WIKISTREAM_CHECKPOINT_PATH", "data/checkpoint.json"),
            metrics_port=int(os.environ.get("WIKISTREAM_METRICS_PORT", "9308")),
        )
