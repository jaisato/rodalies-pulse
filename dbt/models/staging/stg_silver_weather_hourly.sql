{{
    config(
        materialized = "view",
    )
}}

select
    observation_id,
    station_id as weather_station_id,
    station_name as weather_station_name,
    precip_mm,
    wind_gust_kmh,
    temp_c,
    is_adverse_weather,
    cast(observed_at as timestamptz) as observed_ts,
    date_trunc('hour', cast(observed_at as timestamptz)) as observation_hour
from {{ source('raw_silver', 'weather_hourly') }}
