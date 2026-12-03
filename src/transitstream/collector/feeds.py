"""
Decode GTFS-realtime protobuf files and wrap each enetity in an envelope.

Every Kafka message is one feed entity (i.e., one vehicle, one trip update, or one alert)
as JSON, plus where and when it was fetched. Field names follow protobuf JSON (camelCase)
and 64-bit integers arrive as strings, so the Spark job casts them.
"""


from collections.abc import Iterator

def decode_feed(raw: bytes) -> dict:
    """
    Transit agencies broadcast live data using Protocol Buffers (protobuf), which is a compact binary format.
    
    This function decodes those raw bytes using Google's transit schema (`gtfs_realtime_pb2`) and converts 
    the result into a standard python dictionary.
    """
    from google.protobuf.json_format import MessageToDict
    from google.transit import gtfs_realtime_pb2

    message = gtfs_realtime_pb2.FeedMessage()
    message.ParseFromString(raw)
    return MessageToDict(message)

def header_timestamp(feed: dict) -> int:
    """
    Grabs the `timestamp` showing when the transit agency published the feed.
    Uses `.get()` so the code won't crash with a `KeyError` if the header or timestamp is missing, defaulting to 0.
    """
    return int(feed.get("header", {}).get("timestamp", 0))

def build_records(feed_name: str, feed: dict, fetched_at: float) -> Iterator[dict]:
    """
    A `generator function`. It loops through every item in the feed's "entity" list and yields an `envelope`
    dictionary one by one. Each envelope attaches metadata, i.e., which feed it came from and when the feed
    was downloaded.
    """
    stamp = header_timestamp(feed)
    for entity in feed.get("entity", []):
        yield {
            "feed": feed_name,
            "fetched_at": fetched_at,
            "feed_timestamp": stamp,
            "entity_id": entity.get("id"),
            "entity": entity,
        }
