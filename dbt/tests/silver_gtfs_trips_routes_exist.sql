SELECT 
    t.feed_version, 
    t.route_id
FROM {{ ref('silver_gtfs_trips') }} t 
LEFT JOIN {{ ref('silver_gtfs_routes') }} r 
    ON r.feed_version = t.feed_version AND r.route_id = t.route_id 
WHERE r.route_id IS NULL 
GROUP BY 1, 2