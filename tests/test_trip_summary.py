import json

from transitstream.trip_summary.consumer import aggregate, parse_trip

FEED = 1_000_000


def stop(time, relationship="SCHEDULED"):
    body = {"stopSequence": 1, "stopId": "s", "scheduleRelationship": relationship}
    if time is not None:
        body.update(arrival={"time": str(time)}, departure={"time": str(time)})
    return body


def message(trip_id, route, stops):
    return json.dumps(
        {
            "feed": "trip_updates",
            "fetched_at": FEED + 40,
            "feed_timestamp": FEED,
            "entity_id": trip_id,
            "entity": {
                "id": trip_id,
                "tripUpdate": {
                    "trip": {
                        "tripId": trip_id,
                        "routeId": route,
                        "scheduleRelationship": "SCHEDULED",
                    },
                    "stopTimeUpdate": stops,
                },
            },
        }
    ).encode()


def test_a_day_late_trip_is_corrected_and_bad_stops_are_counted_apart():
    trip = parse_trip(
        message(
            "t1",
            "14",
            [
                stop(FEED + 300),
                stop(FEED + 86_400 + 600),  # a live trip dated one day late
                stop(None, "SKIPPED"),
                stop(None, "NO_DATA"),
                stop(-1),  # sentinel
            ],
        )
    )
    assert trip["corrected"] is True
    assert (trip["scheduled"], trip["skipped"], trip["no_data"]) == (2, 1, 2)
    assert (trip["soon10"], trip["soon30"]) == (2, 2)


def test_a_normal_trip_is_not_corrected():
    trip = parse_trip(message("t2", "14", [stop(FEED + 1200), stop(FEED + 3000)]))
    assert trip["corrected"] is False
    assert (trip["soon10"], trip["soon30"]) == (0, 1)


def test_aggregate_groups_by_route_and_counts_a_repeated_trip_once():
    trips = [
        parse_trip(message(i, r, [stop(FEED + 300)]))
        for i, r in (("a", "14"), ("a", "14"), ("b", "14"), ("c", "5"))
    ]
    rows = {row[1]: row for row in aggregate(trips)}
    assert rows["14"][2] == 2 and rows["5"][2] == 1  # trips
