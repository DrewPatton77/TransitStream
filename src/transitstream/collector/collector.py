"""
Polling logic.
"""

import base64
import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass

from transitstream.collector.feeds import build_records, decode_feed, header_timestamp

log = logging.getLogger("collector")

Publish = Callable[[str, str, str], None]  # topic, key, value


@dataclass(frozen=True)
class FeedConfig:
    name: str
    url: str
    topic: str
    interval_s: int
    retry_s: int = 30  # how soon to try again after a failed poll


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
        try:
            raw = self.fetch(feed.url)
        except (
            Exception  # noqa: BLE001
        ) as exc:  # network trouble may occur, so this gap check records it.
            log.warning("%s fetch failed: %s", feed.name, exc)
            self._failed.add(feed.name)
            return 0

        # Logs the size, and retries once before dead-lettering
        log.info("%s: %d bytes", feed.name, len(raw))

        # Checks gaps: if feed was fetched at twice the expected time.
        self._check_gap(feed, fetched_at)
        self._last_ok[feed.name] = fetched_at

        # Decode
        try:
            decoded = self.decode(raw)
        except Exception as exc:  # noqa: BLE001
            self._failed.add(feed.name)
            self._dead_letter(feed, f"decode failed: {exc}", raw=raw)
            return 0

        # Skip unchanged feeds. If the agency has not updated the feed since the last poll, it stops early.
        stamp = header_timestamp(decoded)
        if stamp and self._last_header.get(feed.name) == stamp:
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

    def _event(self, kind: str, detail: dict) -> None:
        payload = {"event": kind, "at": self.now(), **detail}
        log.info("event %s", payload)
        self.publish(self.events_topic, kind, json.dumps(payload))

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
