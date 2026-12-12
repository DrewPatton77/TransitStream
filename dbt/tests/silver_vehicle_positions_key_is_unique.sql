SELECT vehicle_id, feed_ts, COUNT(*) AS n 
FROM {{ ref('silver_vehicle_positions') }}
GROUP BY 1, 2
HAVING COUNT(*) > 1 