-- Raw vehicle positions for the Grafana live view.
-- Safe to run more than once.

CREATE TABLE IF NOT EXISTS vehicle_positions (
    feed_ts    timestamptz      NOT NULL,  -- event time: The feed's own timestamp
    fetched_at timestamptz      NOT NULL,  -- when the collector received it
    vehicle_id text             NOT NULL,
    trip_id    text,
    latitude   double precision NOT NULL CHECK (latitude  BETWEEN -90  AND 90),
    longitude  double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    PRIMARY KEY (vehicle_id, feed_ts)      -- must include the time column on a hypertable.
);

-- One chunk per day, so retention can drop whole days.
SELECT create_hypertable(
    'vehicle_positions',
    by_range('feed_ts', INTERVAL '1 day'),
    if_not_exists => TRUE
);

-- Keep 7 days of raw rows (the long history lives in Databricks).
SELECT add_retention_policy(
    'vehicle_positions',
    INTERVAL '7 days',
    if_not_exists => TRUE
);