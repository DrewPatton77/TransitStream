"""
DataFrame transformations for vehicle positions (no Kafka, no I/O)
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Only the fields we need from the envelope.
SCHEMA = (
    "feed string, fetched_at string, feed_timestamp long, entity_id string, "
    "entity struct<vehicle: struct< "
    "trip: struct<tripId: string>, "
    "position: struct<latitude: double, longitude: double>, "
    "vehicle: struct<id: string>>>"
)


def normalize_vehicle_id(col: Column) -> Column:
    """
    Strip leading zeros but keep at least one character ("0" stays "0").

    The feed moved from "1466" to "01466" partway through collection, so the same bus must map to one id.
    """
    return F.regexp_replace(col, r"^0+(.)", "$1")


def flatten_vehicle_positions(raw: DataFrame) -> DataFrame:
    """
    Rows with unparseable JSON, a missing id, a missing position, or an unparseable fetched_at are dropped.
    feed_ts is used as event time because the vehicle's own timestamp field is off.
    """
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), SCHEMA).alias("m")
    ).select("m.*")
    return (
        parsed.select(
            F.col("feed_timestamp").alias("feed_epoch"),
            F.expr("try_cast(fetched_at AS double)").alias("fetched_epoch"),
            normalize_vehicle_id(F.col("entity.vehicle.vehicle.id")).alias(
                "vehicle_id"
            ),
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
    )


def deduplicate(df: DataFrame, watermark: str = "10 minutes") -> DataFrame:
    return df.withWatermark("feed_ts", watermark).dropDuplicates(
        ["vehicle_id", "feed_ts"]
    )
