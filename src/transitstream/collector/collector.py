"""
Polling logic.
"""

import base64
import json
import logging
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from statistics import median

from transitstream.collector.feeds import build_records, decode_feed, header_timestamp

log = logging.getLogger("collector")

Publish = Callable[[str, str, str], None]  # topic, key, value

SIZE_HISTORY = 20
MIN_SAMPLES = 5
MAX_REJECTS = 10


@dataclass(frozen=True)
class FeedConfig:
    name: str
    url: str
    topic: str
    interval_s: int
    retry_s: int = 30  # how soon to try again after a failed poll
    min_size_ratio: float = 0.0


class Collector:
    def __init__(
        self,
        publish: Publish,
        fetch: Callable[[str], bytes],
        events_topic: str,
        dead_letter_topic: str,
        decode: Callable[[bytes], dict] = decode_feed,
        now: Callable[[], float] = time.time,
    ):
        self.publish = publish
        self.fetch = fetch
        self.events_topic = events_topic
        self.dead_letter_topic = dead_letter_topic
        self.decode = decode
        self.now = now
        self._last_ok: dict[str, float] = {}
        self._last_header: dict[str, int] = {}
        self._sizes: dict[str, deque[int]] = {}
        self._rejects: dict[str, int] = {}
        self._event("collector_started", {})
        self._failed: set[str] = set()

    def poll(self, feed: FeedConfig) -> int:
        """
        Fetch one feed, detect any data gaps, decode protobuf, skips unchanged feeds, and publish its entites.
        Returns how many were published.
        """

        self._failed.discard(feed.name)

        # Fetch one feed.
        fetched_at = self.now()
        started = time.monotonic()
        try:
            raw = self.fetch(feed.url)
        except (
            Exception  # noqa: BLE001
        ) as exc:  # network trouble may occur, so this gap check records it.
            log.warning("%s fetch failed: %s", feed.name, exc)
            self._failed.add(feed.name)
            self._poll_event(feed, fetched_at, started, "fetch_error", error=str(exc))
            return 0

        # Logs the size, and retries once before dead-lettering
        log.info("%s: %d bytes", feed.name, len(raw))

        # Checks gaps: if feed was fetched at twice the expected time.
        self._check_gap(feed, fetched_at)
        self._last_ok[feed.name] = fetched_at

        # Reject a body far below the recent median size before decoding it, i.e.,  a partial file that still decodes.
        size = len(raw)
        if self._too_small(feed, size):
            self._rejects[feed.name] = self._rejects.get(feed.name, 0) + 1
            self._failed.add(feed.name)
            baseline = int(median(self._sizes[feed.name]))
            reason = f"partial feed: {size} bytes vs recent median {baseline}"
            self._dead_letter(feed, reason)
            self._poll_event(
                feed,
                fetched_at,
                started,
                "partial",
                size=size,
                # stamp=header_timestamp(decoded),
                error=reason,
            )
            return 0

        # Decode
        try:
            decoded = self.decode(raw)
        except Exception as exc:  # noqa: BLE001
            if (
                len(raw) % 4096 == 0
            ):  # every truncated source file seen so far ended on a 4 KB boundary
                self._failed.add(feed.name)
                reason = f"truncated feed: {len(raw)} bytes ({len(raw) // 4096} x 4096)"
                self._dead_letter(feed, reason)  # no payload
                self._poll_event(
                    feed, fetched_at, started, "partial", size=len(raw), error=reason
                )
                return 0
            self._failed.add(feed.name)
            self._dead_letter(feed, f"decode failed: {exc}", raw=raw)
            self._poll_event(
                feed, fetched_at, started, "decode_error", size=len(raw), error=str(exc)
            )
            return 0

        # Partial file Guard - rejects partial files so it doesn't record.
        self._rejects[feed.name] = 0
        self._sizes.setdefault(feed.name, deque(maxlen=SIZE_HISTORY)).append(size)

        # Skip unchanged feeds. If the agency has not updated the feed since the last poll, it stops early.
        stamp = header_timestamp(decoded)
        if stamp and self._last_header.get(feed.name) == stamp:
            self._poll_event(
                feed, fetched_at, started, "unchanged", size=len(raw), stamp=stamp
            )
            return 0  # The agency has not refreshed the file yet.
        self._last_header[feed.name] = stamp

        # Publish the entities. Serializes each entity to JSON
        published = 0
        for record in build_records(feed.name, decoded, fetched_at):
            try:
                value = json.dumps(record)
            except (TypeError, ValueError) as exc:
                self._dead_letter(
                    feed, f"serialize failed: {exc}", record_id=record["entity_id"]
                )
                continue  # If decode fails, we record it in the dead-letter topic as such and move on.
            self.publish(feed.topic, str(record["entity_id"]), value)
            published += 1
        self._poll_event(
            feed,
            fetched_at,
            started,
            "ok",
            records=published,
            size=len(raw),
            stamp=stamp,
        )
        return published

    def _check_gap(self, feed: FeedConfig, fetched_at: float) -> None:
        """
        If the elapsed time is more than double the expected `interval_s`, it publishes a "gap" event to a monitoring
        topic, so the downstream systems know that the data was missing.
        """
        last = self._last_ok.get(feed.name)
        if last is not None and fetched_at - last > 2 * feed.interval_s:
            self._event(
                "gap",
                {
                    "feed": feed.name,
                    "from": last,
                    "to": fetched_at,
                    "seconds": fetched_at - last,
                },
            )

    def _too_small(self, feed: FeedConfig, size: int) -> bool:
        """
        True when the body size is far below this feed's recent median size (likely partial)
        """
        if feed.min_size_ratio <= 0:
            return False
        history = self._sizes.setdefault(feed.name, deque(maxlen=SIZE_HISTORY))
        if len(history) < MIN_SAMPLES:
            return False
        if self._rejects.get(feed.name, 0) >= MAX_REJECTS:
            history.clear()  # the new size is likely real - Start a new baseline
            self._rejects[feed.name] = 0
            return False
        return size < feed.min_size_ratio * median(history)

    def _event(self, kind: str, detail: dict, at: float | None = None) -> None:
        payload = {"event": kind, "at": self.now() if at is None else at, **detail}
        (log.debug if kind == "poll" else log.info)("event %s", payload)
        self.publish(self.events_topic, kind, json.dumps(payload))

    def _poll_event(
        self,
        feed: FeedConfig,
        fetched_at: float,
        started: float,
        status: str,
        *,
        records: int = 0,
        size: int | None = None,
        stamp: int | None = None,
        error: str | None = None,
    ) -> None:
        """
        One health row per poll: the feed_health consumer writes these to TimescaleDB.
        status is ok, unchanged, fetch_error or decode_error.
        """
        self._event(
            "poll",
            {
                "feed": feed.name,
                "fetched_at": fetched_at,
                "status": status,
                "http_status": None,
                "records": records,
                "bytes": size,
                "feed_timestamp": stamp or None,
                "duration_ms": int((time.monotonic() - started) * 1000),
                "error": error[:200] if error else None,
            },
            at=fetched_at,
        )

    def _dead_letter(
        self, feed: FeedConfig, reason: str, raw: bytes | None = None, record_id=None
    ):
        log.error("%s dead-lettered: %s", feed.name, reason)
        body = {
            "feed": feed.name,
            "at": self.now(),
            "reason": reason,
            "entity_id": record_id,
        }
        if raw is not None:
            body["raw_base64"] = base64.b64encode(raw).decode("ascii")
        self.publish(self.dead_letter_topic, feed.name, json.dumps(body))

    def failed(self, feed: FeedConfig) -> bool:
        """True if the last poll of this feed failed, so the caller can retry sooner."""
        return feed.name in self._failed
