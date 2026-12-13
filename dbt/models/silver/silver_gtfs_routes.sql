{{ config(materialized='table', alias='gtfs_routes', tags=['gtfs_static']) }}

SELECT 
    feed_version,
    route_id,
    NULLIF(TRIM(route_short_name), '') AS route_short_name,
    NULLIF(TRIM(route_long_name), '') AS route_long_name,
    TRY_CAST(route_type AS INT) AS route_type
FROM {{ source('bronze', 'bronze_gtfs_routes') }}
WHERE route_id IS NOT NULL 
QUALIFY ROW_NUMBER() OVER (PARTITION BY feed_version, route_id ORDER BY loaded_at DESC) = 1