"""
DataFrame transformations for vehicle positions (no Kafka, no I/O)
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Only the fields we need from the envelope.
SCHEMA = (
    "feed string, fetched_at string, feed_timestamp long, entity_id string, "
    "entity struct<vehicle: struct< "
    "trip: struct<tripId: string>, "
    "position: struct<latitude: double, longitude: double>, "
    "vehicle: struct<id: string>>>"
)


def flatten_vehicle_positions(raw: DataFrame) -> DataFrame:
    """
    `raw` has a string column `value` holding the JSON envelope
    """
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), SCHEMA).alias("m")
    ).select("m.*")
    return (
        parsed.select(
            F.col("feed_timestamp").alias("feed_epoch"),
            F.expr("try_cast(fetched_at AS double)").alias("fetched_epoch"),
            F.col("entity.vehicle.vehicle.id").alias("vehicle_id"),
            F.col("entity.vehicle.trip.tripId").alias("trip_id"),
            F.col("entity.vehicle.position.latitude").alias("latitude"),
            F.col("entity.vehicle.position.longitude").alias("longitude"),
        )
        .where(
            F.col("feed_epoch").isNotNull()
            & F.col("fetched_epoch").isNotNull()
            & F.col("vehicle_id").isNotNull()
            & F.col("latitude").isNotNull()
            & F.col("longitude").isNotNull()
        )
        .withColumn("feed_ts", F.col("feed_epoch").cast("timestamp"))
        .withColumn("fetched_at", F.col("fetched_epoch").cast("timestamp"))
        .withWatermark("feed_ts", "10 minutes")
        .dropDuplicates(["vehicle_id", "feed_ts"])
    )


def deduplicate(df: DataFrame, watermark: str = "10 minutes") -> DataFrame:
    return df.withWatermark("feed_ts", watermark).dropDuplicates(
        ["vehicle_id", "feed_ts"]
    )
