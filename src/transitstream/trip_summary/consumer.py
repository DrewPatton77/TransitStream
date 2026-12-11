"""
Summarise trip_updates per poll and route into Timescale.

Rules, from the data checks on the raw feed:
  * only SCHEDULED stop updates with a time > 0 count as predictions; SKIPPED is counted on its own,
    NO_DATA and sentinel times (<= 0) go to no_data_stops;
  * live-tracked trips are dated one day late: a time more than 12 h after the poll gets 86,400 s
    subtracted and the trip counts as corrected (the feed has nothing between +3 h and +22 h);
  * a poll is written only after a newer poll has been seen, so its trips are complete.
If the sink restarts mid-poll, that poll can be written short; the upsert keeps the larger row.
"""

import json
import os
from collections import defaultdict

TOPIC = os.environ.get("TRIP_UPDATES_TOPIC", "transit.trip_updates")
FAR_S = 12 * 3600
SHIFT_S = 86_400

UPSERT = """
INSERT INTO trip_update_summary
    (feed_ts, route_id, trips, corrected_trips, scheduled_stops, skipped_stops,
     no_data_stops, arrivals_10min, arrivals_30min)
VALUES (to_timestamp(%s), %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (feed_ts, route_id) DO UPDATE SET
    trips = EXCLUDED.trips, corrected_trips = EXCLUDED.corrected_trips,
    scheduled_stops = EXCLUDED.scheduled_stops, skipped_stops = EXCLUDED.skipped_stops,
    no_data_stops = EXCLUDED.no_data_stops, arrivals_10min = EXCLUDED.arrivals_10min,
    arrivals_30min = EXCLUDED.arrivals_30min
WHERE EXCLUDED.trips > trip_update_summary.trips
"""


def parse_trip(raw: bytes | str) -> dict | None:
    """One Kafka value -> per-trip counts, or None if the message is malformed."""
    try:
        message = json.loads(raw)
        feed_ts = int(message["feed_timestamp"])
        update = message["entity"]["tripUpdate"]
        trip = update["trip"]
        route, trip_id = str(trip["routeId"]), str(trip["tripId"])
    except ValueError, KeyError, TypeError:
        return None

    scheduled = skipped = no_data = soon10 = soon30 = 0
    corrected = False
    for stop in update.get("stopTimeUpdate") or []:
        relationship = stop.get("scheduleRelationship")
        if relationship == "SKIPPED":
            skipped += 1
            continue
        raw_time = (stop.get("arrival") or {}).get("time") or (
            stop.get("departure") or {}
        ).get("time")
        try:
            predicted = float(raw_time)
        except TypeError, ValueError:
            predicted = 0.0
        if relationship != "SCHEDULED" or predicted <= 0:
            no_data += 1
            continue
        if predicted - feed_ts > FAR_S:
            predicted -= SHIFT_S
            corrected = True
        scheduled += 1
        ahead = predicted - feed_ts
        soon10 += 0 <= ahead <= 600
        soon30 += 0 <= ahead <= 1800
    return {
        "feed_ts": feed_ts,
        "route": route,
        "trip_id": trip_id,
        "corrected": corrected,
        "scheduled": scheduled,
        "skipped": skipped,
        "no_data": no_data,
        "soon10": soon10,
        "soon30": soon30,
    }


def aggregate(trips: list[dict]) -> list[tuple]:
    """Per-trip counts -> one row per (feed_ts, route). A trip id repeated in a poll counts once."""
    seen: set[tuple[int, str]] = set()
    rows: dict[tuple[int, str], list[int]] = defaultdict(lambda: [0] * 7)
    for trip in trips:
        key = (trip["feed_ts"], trip["trip_id"])
        if key in seen:
            continue
        seen.add(key)
        row = rows[(trip["feed_ts"], trip["route"])]
        row[0] += 1
        row[1] += trip["corrected"]
        row[2] += trip["scheduled"]
        row[3] += trip["skipped"]
        row[4] += trip["no_data"]
        row[5] += trip["soon10"]
        row[6] += trip["soon30"]
    return [(feed_ts, route, *counts) for (feed_ts, route), counts in rows.items()]


def run() -> None:
    import psycopg
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
            "group.id": "trip-summary-sink",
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
    print(f"trip-summary-sink: consuming {TOPIC}", flush=True)
    buffer: dict[int, list[dict]] = defaultdict(list)
    while True:
        messages = consumer.consume(num_messages=1000, timeout=5)
        for message in messages:
            if message.error():
                print(f"trip-summary-sink: kafka error {message.error()}", flush=True)
                continue
            trip = parse_trip(message.value())
            if trip is not None:
                buffer[trip["feed_ts"]].append(trip)
        finished = sorted(buffer)[
            :-1
        ]  # every poll except the newest, which may still be arriving
        rows = aggregate([t for feed_ts in finished for t in buffer.pop(feed_ts)])
        if rows:
            with conn.cursor() as cur:
                cur.executemany(UPSERT, rows)
            conn.commit()
            print(
                f"trip-summary-sink: {len(finished)} polls -> {len(rows)} rows",
                flush=True,
            )
        if messages:
            consumer.commit(asynchronous=False)


if __name__ == "__main__":
    run()
