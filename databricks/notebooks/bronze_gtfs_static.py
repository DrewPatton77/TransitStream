# Databricks notebook source
# Bronze - static GTFS, one Delta table per file, every feed version is kept

import spark
from pyspark.sql import functions as F

root = "/Volumes/workspace/transit/landing/gtfs_static"
checkpoints = "/Volumes/workspace/transit/checkpoints"
tables = [
    "agency",
    "calendar",
    "calendar_dates",
    "feed_info",
    "routes",
    "shapes",
    "stop_times",
    "stops",
    "trips",
]

for name in tables:
    try:
        stream = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("pathGlobFilter", f"{name}.txt")
            .option(
                "cloudFiles.schemaLocation", f"{checkpoints}/bronze_gtfs_{name}/schema"
            )
            .load(root)
        )
        clean = stream.toDF(*[c.replace("\ufeff", "").strip() for c in stream.columns])
        (
            clean.withColumn(
                "feed_version",
                F.regexp_extract(
                    F.col("_metadata.file_path"), r"gtfs_static/([^/]+)/", 1
                ),
            )
            .withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("loaded_at", F.current_timestamp())
            .writeStream.option(
                "checkpointLocation", f"{checkpoints}/bronze_gtfs_{name}"
            )
            .trigger(availableNow=True)
            .toTable(f"workspace.transit.bronze_gtfs_{name}")
            .awaitTermination()
        )
        print(f"loaded {name}")
    except Exception as error:  # noqa: BLE001
        print(f"skipped {name}: {str(error).splitlines()[0][:150]}")
