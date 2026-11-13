select
    line_id,
    observation_hour,
    time_band,
    stop_events_count,
    punctuality_pct,
    avg_delay_minutes,
    p95_delay_seconds
from gold.fct_line_hourly_punctuality
order by observation_hour asc, line_id asc
