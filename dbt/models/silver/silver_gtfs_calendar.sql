{{ config(materialized='table', alias='gtfs_calendar', tags=['gtfs_static']) }}

SELECT 
    feed_version,
    service_id,
    monday = '1' AS monday, 
    tuesday = '1' AS tuesday,
    wednesday = '1' AS wednesday,
    thursday = '1' AS thursday,
    friday = '1' AS friday,
    saturday = '1' AS saturday,
    sunday = '1' AS sunday,
    TO_DATE(start_date, 'yyyyMMdd') AS start_date,
    TO_DATE(end_date, 'yyyyMMdd') AS end_date 
FROM {{ source('bronze', 'bronze_gtfs_calendar') }}
WHERE service_id IS NOT NULL 
QUALIFY ROW_NUMBER() OVER (PARTITION BY feed_version, service_id ORDER BY loaded_at DESC) = 1