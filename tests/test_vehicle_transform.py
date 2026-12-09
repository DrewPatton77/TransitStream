import pytest
from helpers import envelope, flatten
from pyspark.sql import functions as F

from transitstream.streaming.transform import deduplicate


def test_flattens_a_vehicle_position(spark):
    df = flatten(spark, envelope())
    row = df.collect()[0]
    assert row.vehicle_id == "1441"
    assert row.trip_id == "75682869"
    assert row.latitude == pytest.approx(51.091587)
    assert row.longitude == pytest.approx(-113.95371)
    assert row.feed_epoch == 1796682634
    assert row.fetched_epoch == pytest.approx(1796682641.406666)
    assert df.select(F.col("feed_ts").cast("long")).first()[0] == 1796682634


def test_rows_without_a_vehicle_id_or_position_are_dropped(spark):
    no_id = envelope(vehicle={"vehicle": {}})
    no_position = envelope(vehicle={"position": {}})
    assert flatten(spark, envelope(), no_id, no_position).count() == 1


def test_malformed_json_is_dropped(spark):
    assert flatten(spark, envelope(), "not json", "").count() == 1


def test_unparseable_fetched_at_is_dropped_not_fatal(spark):
    # Spark 4 runs in ANSI mode, where a plain cast of "abc" would raise an error.
    assert flatten(spark, envelope(fetched_at="abc")).count() == 0


def test_duplicate_vehicle_and_feed_timestamp_is_dropped(spark):
    df = flatten(spark, envelope(), envelope(), envelope(feed_timestamp=1796682664))
    assert deduplicate(df).count() == 2


def test_flatten_alone_does_not_deduplicate(spark):
    # Deduplication belongs in deduplicate(); doing it twice breaks streaming queries.
    assert flatten(spark, envelope(), envelope()).count() == 2
