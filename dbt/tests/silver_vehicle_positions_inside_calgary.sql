SELECT vehicle_id, feed_ts, latitude, longitude 
FROM {{ ref('silver_vehicle_positions') }}
WHERE latitude NOT BETWEEN 50 AND 52 
    OR longitude NOT BETWEEN -115 AND -113