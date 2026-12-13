SELECT 
    st.feed_version, st.trip_id 
FROM {{ ref('silver_gtfs_stop_times') }} st 
LEFT JOIN {{ ref('silver_gtfs_trips') }} t 
    ON t.feed_version = st.feed_version AND t.trip_id = st.trip_id 
WHERE t.trip_id IS NULL 
GROUP BY 1, 2