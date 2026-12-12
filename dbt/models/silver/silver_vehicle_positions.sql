{{ config(
    alias='vehicle_positions',
    incremental_strategy='merge',
    unique_key=['vehicle_id', 'feed_ts']
) }}

-- Silver: normalized ids, one row per (vehicle_id, feed_ts), with only complete rows.
SELECT
    REGEXP_REPLACE(vehicle_id, '^0+(.)', '$1') AS vehicle_id,
    trip_id,
    latitude,
    longitude,
    feed_ts,
    fetched_at,
    loaded_at
FROM {{ source('bronze', 'bronze_vehicle_positions') }}
WHERE vehicle_id IS NOT NULL AND feed_ts IS NOT NULL 
    AND latitude IS NOT NULL AND longitude IS NOT NULL 
    AND NOT (latitude = 0 AND longitude = 0)
{% if is_incremental() %}
    AND loaded_at > (SELECT COALESCE(MAX(loaded_at), TIMESTAMP'1970-01-01') FROM {{ this }})
{% endif %}
QUALIFY ROW_NUMBER() OVER(
    PARTITION BY REGEXP_REPLACE(vehicle_id, '^0+(.)', '$1'), feed_ts
    ORDER BY loaded_at DESC
) = 1 