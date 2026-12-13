{{ config(materialized='table', alias='gtfs_stops', tags=['gtfs_static']) }}

SELECT 
    feed_version,
    stop_id,
    NULLIF(TRIM(stop_name), '') AS stop_name,
    TRY_CAST(stop_lat AS DOUBLE) AS stop_lat,
    TRY_CAST(stop_lon AS DOUBLE) AS stop_lon,
    TRY_CAST(location_type AS INT) AS location_type 
FROM {{ source('bronze', 'bronze_gtfs_stops') }}
WHERE stop_id IS NOT NULL 
QUALIFY ROW_NUMBER() OVER (PARTITION BY feed_version, stop_id ORDER BY loaded_at DESC) = 1