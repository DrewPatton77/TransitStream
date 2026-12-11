import json
from dataclasses import replace

import pytest

from transitstream.collector.collector import Collector, FeedConfig
from transitstream.collector.feeds import build_records

FEED = FeedConfig(
    "vehicle_positions", "http://example/vp.pb", "transit.vehicle_positions", 30
)


def make_collector(decode, fetch=lambda url: b"raw", clock=None):
    sent = []
    ticks = iter(clock) if clock else None
    collector = Collector(
        publish=lambda topic, key, value: sent.append((topic, key, json.loads(value))),
        fetch=fetch,
        events_topic="events",
        dead_letter_topic="dead",
        decode=decode,
        now=(lambda: next(ticks)) if ticks else (lambda: 1000.0),
    )
    sent.clear()  # drop the collector_started event
    return collector, sent


def feed_dict(ts, ids):
    return {"header": {"timestamp": str(ts)}, "entity": [{"id": i} for i in ids]}


def test_envelope_carries_feed_time_and_entity():
    records = list(build_records("alerts", feed_dict(1700, ["a"]), fetched_at=1701.5))
    assert records == [
        {
            "feed": "alerts",
            "fetched_at": 1701.5,
            "feed_timestamp": 1700,
            "entity_id": "a",
            "entity": {"id": "a"},
        }
    ]


def test_unchanged_feed_timestamp_is_not_republished():
    collector, sent = make_collector(lambda raw: feed_dict(1700, ["a", "b"]))
    assert collector.poll(FEED) == 2
    assert collector.poll(FEED) == 0
    assert len([m for m in sent if m[1] != "poll"]) == 2


def test_malformed_feed_goes_to_dead_letter_and_nothing_is_published():
    def bad(raw):
        raise ValueError("truncated protobuf")

    collector, sent = make_collector(bad)
    assert collector.poll(FEED) == 0
    assert [topic for topic, key, _ in sent if key != "poll"] == ["dead"]
    assert "truncated protobuf" in sent[0][2]["reason"]


def test_long_silence_between_successful_polls_emits_a_gap_event():
    collector, sent = make_collector(
        lambda raw: feed_dict(1, []), clock=[1000.0, 1000.0, 1500.0, 1500.0, 1500.0]
    )
    collector.poll(FEED)
    collector.poll(FEED)
    gaps = [value for topic, key, value in sent if topic == "events" and key != "poll"]
    assert len(gaps) == 1 and gaps[0]["event"] == "gap" and gaps[0]["seconds"] == 500.0


def test_decode_real_protobuf():
    pytest.importorskip("google.transit.gtfs_realtime_pb2")
    from google.transit import gtfs_realtime_pb2

    from transitstream.collector.feeds import decode_feed

    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = 1700000000
    entity = message.entity.add()
    entity.id = "bus-1"
    entity.vehicle.trip.trip_id = "t1"
    decoded = decode_feed(message.SerializeToString())
    assert decoded["header"]["timestamp"] == "1700000000"
    assert decoded["entity"][0]["vehicle"]["trip"]["tripId"] == "t1"


def test_failed_poll_is_flagged_until_a_poll_succeeds():
    results = iter([ValueError("truncated"), feed_dict(1700, ["a"])])

    def flaky(raw):
        result = next(results)
        if isinstance(result, Exception):
            raise result
        return result

    collector, _ = make_collector(flaky)
    collector.poll(FEED)
    assert collector.failed(FEED)
    collector.poll(FEED)
    assert not collector.failed(FEED)


def test_failed_fetch_publishes_a_poll_event():
    sent = []

    def boom(url):
        raise OSError("down")

    collector = Collector(
        publish=lambda topic, key, value: sent.append((topic, json.loads(value))),
        fetch=boom,
        events_topic="events",
        dead_letter_topic="dead",
    )
    collector.poll(FeedConfig("vehicle_positions", "http://x", "t", 30))

    polls = [v for topic, v in sent if topic == "events" and v["event"] == "poll"]
    assert len(polls) == 1
    assert (
        polls[0]["status"] == "fetch_error" and polls[0]["feed"] == "vehicle_positions"
    )


def test_unchanged_feed_emits_an_unchanged_poll_event():
    collector, sent = make_collector(lambda raw: feed_dict(1700, ["a"]))
    collector.poll(FEED)
    collector.poll(FEED)
    statuses = [v["status"] for _, key, v in sent if key == "poll"]
    assert statuses == ["ok", "unchanged"]


def _sized_collector(sizes):
    sent = []
    stamps = iter(range(1, 1000))
    collector = Collector(
        publish=lambda topic, key, value: sent.append((topic, key, json.loads(value))),
        fetch=lambda url: b"x" * next(sizes),
        events_topic="events",
        dead_letter_topic="dead",
        decode=lambda raw: feed_dict(next(stamps), ["a"]),
    )
    return collector, sent, replace(FEED, min_size_ratio=0.5)


def test_a_body_far_below_the_recent_median_is_rejected_as_partial():
    collector, sent, feed = _sized_collector(iter([1000] * 5 + [300]))
    results = [collector.poll(feed) for _ in range(6)]
    assert results == [1, 1, 1, 1, 1, 0]
    statuses = [v["status"] for _, key, v in sent if key == "poll"]
    assert statuses[-1] == "partial"
    assert "dead" in [topic for topic, _, _ in sent]


def test_a_sustained_drop_is_accepted_after_repeated_rejections():
    collector, _size, feed = _sized_collector(iter([1000] * 5 + [300] * 11))
    results = [collector.poll(feed) for _ in range(16)]
    assert results[5:15] == [0] * 10  # ten rejections
    assert results[15] == 1  # the eleventh small body becomes the new baseline
