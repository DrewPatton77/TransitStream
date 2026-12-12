# Databricks notebook source
# Bronze: Auto Loader picks up new Parquet files from the landing volume

import spark
from pyspark.sql import functions as F

landing = "/Volumes/workspace/transit/landing/vehicle_positions"
checkpoint = "/Volumes/workspace/transit/checkpoints/bronze_vehicle_positions"

query = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", f"{checkpoint}/schema")
    .load(landing)
    .withColumn("source_file", F.col("_metadata.file_path"))
    .withColumn("loaded_at", F.current_timestamp())
    .writeStream.option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable("workspace.transit.bronze_vehicle_positions")
)
query.awaitTermination()
