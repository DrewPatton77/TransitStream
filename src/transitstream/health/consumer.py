"""
Consume per-poll eveent from Kafka into the feed_health table.

Low volume, so a plain consumer instead of Spark. Offsets are committed only after
the database commit (at-least-once). The insert ignores duplicates
"""

import json
import os

TOPIC = os.environ.get("EVENTS_TOPIC", "transit.collector_events")

INSERT = """
    INSERT INTO feed_health
        (polled_at, feed, status, http_status, records, bytes, feed_timestamp, duration_ms, error)
    VALUES 
        (to_timestamp(%s::double precision), %s, %s, %s, %s, %s,
         to_timestamp(%s::double precision), %s, %s)
    ON CONFLICT (feed, polled_at) DO NOTHING
"""


def parse_poll_event(raw: bytes | str) -> tuple | None:
    """
    One Kafka value -> insert row, or None for non-poll or malformed events
    """
    try:
        event = json.loads(raw)
    except ValueError, TypeError:
        return None
    if not isinstance(event, dict) or event.get("event") != "poll":
        return None
    try:
        polled_at = float(event["fetched_at"])
        feed = str(event["feed"])
        status = str(event["status"])
    except KeyError, TypeError, ValueError:
        return None
    feed_ts = event.get("feed_timestamp")
    return (
        polled_at,
        feed,
        status,
        event.get("http_status"),
        event.get("records"),
        event.get("bytes"),
        float(feed_ts) if feed_ts is not None else None,
        event.get("duration_ms"),
        event.get("error"),
    )


def run() -> None:
    import psycopg
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
            "group.id": "feed-health-sink",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])
    conn = psycopg.connect(
        host=os.environ.get("TIMESCALE_HOST", "timescaledb"),
        port=int(os.environ.get("TIMESCALE_PORT", "5432")),
        dbname="transit",
        user="transit",
        password=os.environ["TIMESCALE_PASSWORD"],
    )
    print(f"feed-health: consuming {TOPIC}", flush=True)
    while True:
        messages = consumer.consume(num_messages=500, timeout=5)
        rows = []
        for message in messages:
            if message.error():
                print(f"feed-health: kafka error {message.error()}", flush=True)
                continue
            row = parse_poll_event(message.value())
            if row is not None:
                rows.append(row)
        if rows:
            with conn.cursor() as cur:
                cur.executemany(INSERT, rows)
            conn.commit()
            print(f"feed-health: wrote {len(rows)} polls", flush=True)
        if messages:
            consumer.commit(asynchronous=False)


if __name__ == "__main__":
    run()
