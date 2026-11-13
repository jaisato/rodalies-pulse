{{
    config(
        materialized = "table",
    )
}}

select
    alert_id,
    provider,
    line_id,
    stop_id,
    cause,
    severity,
    description_text,
    active_start_ts,
    feed_ts,
    detection_latency_seconds,
    round(detection_latency_seconds / 60.0, 2) as detection_latency_minutes,
    detection_latency_seconds <= 300.0 as within_5min_detection_sla
from {{ ref('stg_silver_line_incidents') }}
qualify row_number() over (partition by alert_id order by feed_ts asc, line_id asc) = 1
