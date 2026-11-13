{{
    config(
        materialized = "table",
    )
}}

select
    a.event_id,
    a.trip_id,
    a.line_id,
    a.stop_id,
    a.stop_name,
    a.comarca,
    a.weather_station_id,
    a.arrival_delay_seconds,
    a.departure_delay_seconds,
    round(a.delay_minutes, 2) as delay_minutes,
    a.schedule_relationship,
    a.is_on_time,
    a.is_severe_incident,
    {{ classify_delay_bucket('a.arrival_delay_seconds', 'a.schedule_relationship') }} as delay_bucket,
    {{ classify_time_band('a.event_ts') }} as time_band,
    coalesce(w.precip_mm, 0.0) as precip_mm,
    coalesce(w.wind_gust_kmh, 0.0) as wind_gust_kmh,
    coalesce(w.is_adverse_weather, false) as is_adverse_weather,
    a.ingest_latency_seconds,
    a.event_ts,
    a.observation_hour
from {{ ref('stg_silver_stop_arrivals') }} as a
left join {{ ref('stg_silver_weather_hourly') }} as w
    on a.weather_station_id = w.weather_station_id
    and a.observation_hour = w.observation_hour
