import json

from transitstream.health.consumer import parse_poll_event


def _event(**overrides):
    base = {
        "event": "poll",
        "feed": "vehicle_positions",
        "fetched_at": "1796870209.5",
        "status": "ok",
        "http_status": 200,
        "records": 412,
        "bytes": 21000,
        "feed_timestamp": 1796870200,
        "duration_ms": 180,
        "error": None,
    }
    return json.dumps({**base, **overrides}).encode()


def test_poll_event_becomes_an_insert_row():
    row = parse_poll_event(_event())
    assert row == (
        1796870209.5,
        "vehicle_positions",
        "ok",
        200,
        412,
        21000,
        1796870200.0,
        180,
        None,
    )


def test_error_poll_without_feed_timestamp_is_kept():
    row = parse_poll_event(
        _event(
            status="error",
            http_status=None,
            records=0,
            feed_timestamp=None,
            error="Timeout",
        )
    )
    assert row[2] == "error" and row[6] is None and row[8] == "Timeout"


def test_other_events_and_garbage_are_ignored():
    assert parse_poll_event(json.dumps({"event": "collector_started"}).encode()) is None
    assert parse_poll_event(b"not json") is None
    assert parse_poll_event(_event(fetched_at="soon")) is None
