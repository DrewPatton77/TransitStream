SELECT 
    feed_version, 
    trip_id,
    stop_sequence,
    COUNT(*) AS n 
FROM {{ ref('silver_gtfs_stop_times') }}
GROUP BY 1, 2, 3 
HAVING COUNT(*) > 1