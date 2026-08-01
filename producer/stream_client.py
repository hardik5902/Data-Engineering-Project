from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Callable

import requests
from sseclient import SSEClient

from producer import metrics

logger = logging.getLogger(__name__)

INITIAL_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 60.0
REQUEST_TIMEOUT = (10, 60)  # (connect, read) — read timeout catches a silently dead connection


class Checkpoint:
    """Persists the last-seen SSE event id so a restart can resume with Last-Event-ID."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def load(self) -> str | None:
        if not self.path.exists():
            return None
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            return data.get("last_event_id")
        except (json.JSONDecodeError, OSError):
            return None

    def save(self, last_event_id: str) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps({"last_event_id": last_event_id, "saved_at": time.time()}), encoding="utf-8"
        )
        tmp.replace(self.path)
        metrics.checkpoint_last_saved_ts.set(time.time())


class StreamClient:
    """SSE client with reconnect/backoff and lastEventId resume.

    `on_event(payload, ingest_ts, raw_data)` fires for every parsed event, canary or not —
    filtering canaries is the caller's job, since the caller also decides what counts as
    a liveness metric vs a data event.

    The checkpoint only advances every `checkpoint_every` events, and only after
    `flush_before_checkpoint()` returns. In main.py that callback flushes the Kafka
    producer, so the persisted lastEventId never points past data Kafka hasn't
    acknowledged — that's what bounds the gap on kill -9 / restart.
    """

    def __init__(
        self,
        url: str,
        user_agent: str,
        checkpoint_path: Path,
        on_event: Callable[[dict, float, str], None],
        on_parse_error: Callable[[str, Exception], None],
        flush_before_checkpoint: Callable[[], None],
        checkpoint_every: int = 50,
    ) -> None:
        self.url = url
        self.user_agent = user_agent
        self.checkpoint = Checkpoint(checkpoint_path)
        self.on_event = on_event
        self.on_parse_error = on_parse_error
        self.flush_before_checkpoint = flush_before_checkpoint
        self.checkpoint_every = checkpoint_every
        self._stop = False
        self._events_since_checkpoint = 0
        self._pending_last_event_id: str | None = None

    def stop(self) -> None:
        self._stop = True

    def run(self) -> None:
        backoff = INITIAL_BACKOFF_SECONDS
        while not self._stop:
            headers = {"User-Agent": self.user_agent}
            last_id = self.checkpoint.load()
            if last_id:
                headers["Last-Event-ID"] = last_id
                logger.info("Resuming from checkpoint: %s", last_id)

            try:
                response = requests.get(self.url, stream=True, headers=headers, timeout=REQUEST_TIMEOUT)
                response.raise_for_status()
                client = SSEClient(response)
                logger.info("Connected to %s", self.url)
                backoff = INITIAL_BACKOFF_SECONDS

                for sse_event in client.events():
                    if self._stop:
                        break
                    if not sse_event.data:
                        continue
                    self._handle(sse_event)

            except requests.RequestException as exc:
                logger.warning("Stream connection error: %s", exc)
            except Exception:  # noqa: BLE001 — a parse/transport hiccup must not kill the loop
                logger.exception("Unexpected stream error")

            if self._stop:
                break

            self._checkpoint_now()  # flush whatever's pending before we sleep and reconnect
            metrics.reconnects_total.inc()
            logger.info("Reconnecting in %.1fs", backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)

    def _handle(self, sse_event) -> None:
        ingest_ts = time.time()
        try:
            payload = json.loads(sse_event.data)
        except json.JSONDecodeError as exc:
            self.on_parse_error(sse_event.data, exc)
        else:
            self.on_event(payload, ingest_ts, sse_event.data)

        if sse_event.id:
            self._pending_last_event_id = sse_event.id
            self._events_since_checkpoint += 1
            if self._events_since_checkpoint >= self.checkpoint_every:
                self._checkpoint_now()

    def _checkpoint_now(self) -> None:
        if not self._pending_last_event_id:
            return
        self.flush_before_checkpoint()
        self.checkpoint.save(self._pending_last_event_id)
        self._events_since_checkpoint = 0
