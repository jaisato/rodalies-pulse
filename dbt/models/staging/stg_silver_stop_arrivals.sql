{{
    config(
        materialized = "view",
    )
}}

-- Parses UTC timestamps & normalizes stop arrival metrics from Iceberg Silver
select
    event_id,
    trip_id,
    route_id as line_id,
    stop_id,
    stop_name,
    comarca,
    weather_station_id,
    arrival_delay_seconds,
    departure_delay_seconds,
    greatest(0.0, arrival_delay_seconds / 60.0) as delay_minutes,
    schedule_relationship,
    is_on_time,
    is_severe_incident,
    ingest_latency_seconds,
    cast(feed_timestamp as timestamptz) as event_ts,
    date_trunc('hour', cast(feed_timestamp as timestamptz)) as observation_hour,
    cast(ingested_at as timestamptz) as ingested_ts
from {{ source('raw_silver', 'stop_arrivals') }}
