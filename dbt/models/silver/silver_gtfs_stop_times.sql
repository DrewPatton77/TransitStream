{{ config(materialized='table', alias='gtfs_stop_times', tags=['gtfs_static']) }}

select
    feed_version,
    trip_id,
    try_cast(stop_sequence as int)       as stop_sequence,
    stop_id,
    {{ gtfs_seconds('arrival_time') }}   as arrival_s,
    {{ gtfs_seconds('departure_time') }} as departure_s
from {{ source('bronze', 'bronze_gtfs_stop_times') }}
where trip_id is not null
  and try_cast(stop_sequence as int) is not null
qualify row_number() over (
    partition by feed_version, trip_id, try_cast(stop_sequence as int)
    order by loaded_at desc
) = 1