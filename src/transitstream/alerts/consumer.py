"""
Consume alerts from Kafka into the alerts table.

The feed re-publishes every alert on every poll, so messages are hashed by content and collapsed:
one row per (entity_id, content_hash) with the first and last time it was seen.
Offsets are committed after the database commit, and the upsert is idempotent.
"""

import hashlib
import html
import json
import os
import re

TOPIC = os.environ.get("ALERTS_TOPIC", "transit.alerts")

UPSERT = """
INSERT INTO alerts
    (entity_id, content_hash, first_seen, last_seen, effect, title, description,
     routes, stops, active_start, active_end)
VALUES
    (%s, %s, to_timestamp(%s::double precision), to_timestamp(%s::double precision), %s, %s, %s,
     %s, %s, to_timestamp(%s::double precision), to_timestamp(%s::double precision))
ON CONFLICT (entity_id, content_hash) DO UPDATE SET
    first_seen = LEAST(alerts.first_seen, EXCLUDED.first_seen),
    last_seen = GREATEST(alerts.last_seen, EXCLUDED.last_seen)
"""

EFFECT = re.compile(r'data-effect="([A-Z_]+)"')
BOLD = re.compile(r"<b>(.*?)</b>", re.DOTALL)
TAG = re.compile(r"<[^>]+>")


def _plain(markup: str) -> str:
    """HTML to one line of plain text."""
    return re.sub(r"\s+", " ", html.unescape(TAG.sub(" ", markup))).strip()


def _text(translated) -> str:
    """First translation of a GTFS-realtime TranslatedString, or an empty string."""
    try:
        return translated["translation"][0]["text"] or ""
    except KeyError, IndexError, TypeError:
        return ""


def _epoch(value) -> float | None:
    try:
        return float(value)
    except TypeError, ValueError:
        return None


def parse_alert(raw: bytes | str) -> dict | None:
    """One Kafka value -> a dict of alert fields, or None if the message is malformed."""
    try:
        message = json.loads(raw)
        alert = message["entity"]["alert"]
        entity_id = str(message["entity_id"])
        seen = float(message["fetched_at"])  # a number or a numeric string
    except ValueError, KeyError, TypeError:
        return None
    if not isinstance(alert, dict):
        return None

    markup = _text(alert.get("descriptionText"))
    effect = EFFECT.search(markup)
    bold = BOLD.search(markup)
    description = _plain(markup)
    title = _text(alert.get("headerText")) or (
        _plain(bold.group(1)) if bold else description[:120]
    )

    entities = [e for e in (alert.get("informedEntity") or []) if isinstance(e, dict)]
    routes = sorted({str(e["routeId"]) for e in entities if e.get("routeId")})
    stops = sorted({str(e["stopId"]) for e in entities if e.get("stopId")})

    periods = [p for p in (alert.get("activePeriod") or []) if isinstance(p, dict)]
    starts = [s for s in (_epoch(p.get("start")) for p in periods) if s is not None]
    ends = [e for e in (_epoch(p.get("end")) for p in periods) if e is not None]
    start, end = (min(starts) if starts else None), (max(ends) if ends else None)

    # The hash covers what defines the alert; fetch time and header timestamp are left out on purpose.
    content = {
        "effect": effect.group(1) if effect else None,
        "title": title,
        "description": markup,
        "routes": routes,
        "stops": stops,
        "start": start,
        "end": end,
    }
    content_hash = hashlib.sha256(
        json.dumps(content, sort_keys=True).encode()
    ).hexdigest()[:32]

    return {
        "entity_id": entity_id,
        "content_hash": content_hash,
        "seen": seen,
        "effect": content["effect"],
        "title": title,
        "description": description,
        "routes": routes,
        "stops": stops,
        "start": start,
        "end": end,
    }


def collapse(alerts: list[dict]) -> list[tuple]:
    """One upsert row per (entity_id, content_hash), keeping the first and last time it was seen."""
    merged: dict[tuple[str, str], dict] = {}
    for alert in alerts:
        key = (alert["entity_id"], alert["content_hash"])
        current = merged.get(key)
        if current is None:
            merged[key] = {
                **alert,
                "first_seen": alert["seen"],
                "last_seen": alert["seen"],
            }
        else:
            current["first_seen"] = min(current["first_seen"], alert["seen"])
            current["last_seen"] = max(current["last_seen"], alert["seen"])
    return [
        (
            a["entity_id"],
            a["content_hash"],
            a["first_seen"],
            a["last_seen"],
            a["effect"],
            a["title"],
            a["description"],
            a["routes"],
            a["stops"],
            a["start"],
            a["end"],
        )
        for a in merged.values()
    ]


def run() -> None:
    import psycopg
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
            "group.id": "alerts-sink",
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
    print(f"alerts-sink: consuming {TOPIC}", flush=True)
    while True:
        messages = consumer.consume(num_messages=500, timeout=5)
        alerts = []
        for message in messages:
            if message.error():
                print(f"alerts-sink: kafka error {message.error()}", flush=True)
                continue
            alert = parse_alert(message.value())
            if alert is not None:
                alerts.append(alert)
        rows = collapse(alerts)
        if rows:
            with conn.cursor() as cur:
                cur.executemany(UPSERT, rows)
            conn.commit()
            print(
                f"alerts-sink: {len(alerts)} messages -> {len(rows)} rows", flush=True
            )
        if messages:
            consumer.commit(asynchronous=False)


if __name__ == "__main__":
    run()
