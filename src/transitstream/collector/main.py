"""
Entry point: load config, connect to Kafka, poll each feed at its own interval
"""

import logging
import os
import signal
import time

import requests
import yaml

from transitstream.collector.collector import Collector, FeedConfig

log = logging.getLogger("collector")


def load_config(path: str) -> dict:
    """
    Read settings from a YAML file defaulting to config/pipeline.yml or overridden via PIPELINE_CONFIG.
    """
    with open(path) as handle:
        return yaml.safe_load(handle)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    cfg = load_config(os.environ.get("PIPELINE_CONFIG", "config/pipeline.yml"))
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", cfg["kafka"]["bootstrap_servers"])

    from confluent_kafka import Producer

    producer = Producer(
        {"bootstrap.servers": bootstrap, "compression.type": "zstd"}
    )  # connects to Kafka with `zstd` compression, which shrinks repetitive JSON transit payloads.

    def on_delivery(err, msg):
        if err is not None:
            log.error("delivery failed for %s: %s", msg.topic(), err)

    def publish(topic: str, key: str, value: str) -> None:
        producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
        producer.poll(0)

    session = requests.Session()
    timeout = (cfg["http"]["connect_timeout_s"], cfg["http"]["read_timeout_s"])

    def fetch(url: str) -> bytes:
        response = session.get(url, timeout=timeout)
        response.raise_for_status()
        body = response.content
        expected = response.headers.get("Content-Length")
        # Content-Length counts the compressed bytes, so only compare when the body isn't compressed.
        if (
            expected is not None
            and "Content-Encoding" not in response.headers
            and len(response.content) != int(expected)
        ):
            raise ValueError(
                f"truncated download: got {len(response.content)} of {expected} bytes"
            )
        if not body:
            raise ValueError("empty response")
        return body

    feeds = [FeedConfig(**item) for item in cfg["feeds"]]
    collector = Collector(
        publish=publish,
        fetch=fetch,
        events_topic=cfg["kafka"]["events_topic"],
        dead_letter_topic=cfg["kafka"]["dead_letter_topic"],
    )

    # Catch SIGINT (Ctrl + C) and SIGTERM (Docker stops) to flip running = False,
    # letting the current poll finish instead of killing the process mid-write.

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    due = {
        feed.name: 0.0 for feed in feeds
    }  # Start at 0.0 so feeds poll immediately on startup.
    while running:
        now = time.monotonic()  # Track when each feed is next due to be polled.
        for feed in feeds:
            if now >= due[feed.name]:
                count = collector.poll(feed)
                log.info("%s: %d records", feed.name, count)
                delay = feed.retry_s if collector.failed(feed) else feed.interval_s
                due[feed.name] = (
                    time.monotonic() + delay
                )  # reschedule at now + feed.interval_s
        time.sleep(
            max(0.0, min(1.0, min(due.values()) - time.monotonic()))
        )  # sleep in short increments so the script stays responsive to shutdown signals.

    producer.flush(
        10
    )  # Waits 10 seconds on exit to ensure all queued messages in memory are delivered to Kafka before shutting down.


if __name__ == "__main__":
    main()
