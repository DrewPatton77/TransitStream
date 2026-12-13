{{ config(materialized='table', alias='gtfs_trips', tags=['gtfs_static']) }}

SELECT
    feed_version,
    trip_id,
    route_id,
    service_id,
    NULLIF(TRIM(trip_headsign), '') AS trip_headsign,
    TRY_CAST(direction_id AS INT) AS direction_id 
FROM {{ source('bronze', 'bronze_gtfs_trips') }}
WHERE trip_id IS NOT NULL 
QUALIFY ROW_NUMBER() OVER (PARTITION BY feed_version, trip_id ORDER BY loaded_at DESC) = 1