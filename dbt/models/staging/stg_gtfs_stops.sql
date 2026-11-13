{{
    config(
        materialized = "view",
    )
}}

-- Casts coordinates & preserves UTF-8 Catalan station names
select
    trim(stop_id) as stop_id,
    trim(stop_name) as stop_name,
    try_cast(stop_lat as double) as stop_lat,
    try_cast(stop_lon as double) as stop_lon,
    trim(weather_station_id) as weather_station_id,
    trim(comarca) as comarca
from {{ source('raw_silver', 'gtfs_stops') }}
where trim(stop_id) is not null
