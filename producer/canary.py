from __future__ import annotations

from typing import Any


def is_canary(event: dict[str, Any]) -> bool:
    """Canary events are liveness pings Wikimedia injects into every stream.

    Confirmed against the live stream (2026-08-01): canary events carry only
    `$schema` and `meta`, with `meta.domain == "canary"`. No other top-level
    fields are present, so callers must not assume the normal event shape.
    """
    return event.get("meta", {}).get("domain") == "canary"
