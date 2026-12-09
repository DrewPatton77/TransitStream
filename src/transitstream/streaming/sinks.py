"""
Where each micro-batch goes: Timescale for the live view and Parquet for Databricks
"""

import os

import psycopg
from pyspark.sql import DataFrame

LANDING_DIR = os.environ.get("LANDING_DIR", "/data/landing")

INSERT_SQL = """
    INSERT INTO vehicle_positions 
        (feed_ts, fetched_at, vehicle_id, trip_id, latitude, longitude)
    VALUES 
        (to_timestamp(%s::double precision), to_timestamp(%s::double precision),
        %s, %s, %s, %s)
    ON CONFLICT (vehicle_id, feed_ts) DO NOTHING 
"""


def write_timescale(batch_df: DataFrame, batch_id: int) -> None:
    """
    Insert one micro-batch. Rows that already exists are skipped, meaning replays are safe
    """
    rows = [
        tuple(r)
        for r in batch_df.select(
            "feed_epoch",
            "fetched_epoch",
            "vehicle_id",
            "trip_id",
            "latitude",
            "longitude",
        ).collect()
    ]
    if not rows:
        return
    with (
        psycopg.connect(
            host=os.environ.get("TIMESCALE_HOST", "timescaledb"),
            port=int(os.environ.get("TIMESCALE_PORT", "5432")),
            dbname="transit",
            user="transit",
            password=os.environ["TIMESCALE_PASSWORD"],
        ) as conn,
        conn.cursor() as cur,
    ):
        cur.executemany(INSERT_SQL, rows)
    print(f"timescale: batch {batch_id}, {len(rows)} rows", flush=True)


def write_landing(batch_df: DataFrame, batch_id: int) -> None:
    """
    One Parquet folder per batch. The path uses the batch id, meaning a replay will overwrite itself
    """
    batch_df.persist()
    try:
        if batch_df.isEmpty():
            return
        (
            batch_df.select(
                "feed_ts",
                "fetched_at",
                "vehicle_id",
                "trip_id",
                "latitude",
                "longitude",
            )
            .coalesce(1)
            .write.mode("overwrite")
            .parquet(f"{LANDING_DIR}/vehicle_positions/batch_{batch_id:010d}")
        )
        print(f"landing: batch {batch_id} written", flush=True)
    finally:
        batch_df.unpersist()
