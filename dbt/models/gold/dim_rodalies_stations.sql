{{
    config(
        materialized = "table",
    )
}}

select
    stop_id,
    stop_name,
    stop_lat,
    stop_lon,
    weather_station_id,
    comarca
from {{ ref('stg_gtfs_stops') }}
