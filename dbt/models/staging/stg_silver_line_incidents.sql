{{
    config(
        materialized = "view",
    )
}}

select
    alert_id,
    provider,
    route_id as line_id,
    stop_id,
    cause,
    severity,
    description_text,
    cast(active_period_start as timestamptz) as active_start_ts,
    cast(feed_timestamp as timestamptz) as feed_ts,
    detection_latency_seconds
from {{ source('raw_silver', 'line_incidents') }}
