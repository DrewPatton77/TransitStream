"""
Local Spark job: Kafka vehicle positions -> Timescale and Parquet landing files
"""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from transitstream.streaming.sinks import write_landing, write_timescale
from transitstream.streaming.transform import deduplicate, flatten_vehicle_positions

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
TOPIC = "transit.vehicle_positions"
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/data/checkpoints")


def build_stream(spark: SparkSession) -> DataFrame:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")  # only used on the very first run
        .option("maxOffsetsPerTrigger", 50000)  # keeps catch-up batches a sane size
        .option("failOnDataLoss", "false")
        .load()
        .select(F.col("value").cast("string").alias("value"))
    )
    return deduplicate(flatten_vehicle_positions(raw))


def main() -> None:
    spark = SparkSession.builder.appName("vehicle_positions").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Two queries from the same source: a fast one for the live view,
    # and a slow one so that the landing files are not tiny.
    (
        build_stream(spark)
        .writeStream.foreachBatch(write_timescale)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/vehicle_positions_timescale")
        .trigger(processingTime="30 seconds")
        .start()
    )
    (
        build_stream(spark)
        .writeStream.foreachBatch(write_landing)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/vehicle_positions_landing")
        .trigger(processingTime="5 minutes")
        .start()
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
