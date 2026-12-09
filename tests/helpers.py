import json

from transitstream.streaming.transform import flatten_vehicle_positions


def envelope(vehicle: dict | None = None, **top) -> str:
    """A collector envelope like the real sample; `vehicle` overrides vehicle fields."""
    entity_vehicle = {
        "trip": {"tripId": "75682869"},
        "position": {"latitude": 51.091587, "longitude": -113.95371},
        "vehicle": {"id": "1441"},
    }
    entity_vehicle.update(vehicle or {})
    message = {
        "feed": "vehicle_positions",
        "fetched_at": "1796682641.406666",
        "feed_timestamp": 1796682634,
        "entity_id": "75682869",
        "entity": {"id": "75682869", "vehicle": entity_vehicle},
    }
    message.update(top)
    return json.dumps(message)


def flatten(spark, *payloads):
    raw = spark.createDataFrame([(p,) for p in payloads], "value string")
    return flatten_vehicle_positions(raw)
