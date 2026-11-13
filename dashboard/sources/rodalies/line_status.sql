select
    line_id,
    line_name,
    route_color_hex,
    corridor_type,
    operational_status,
    punctuality_pct,
    avg_delay_minutes,
    p95_delay_seconds,
    severe_incidents,
    weather_explained_share_pct,
    coalesce(active_alert_text, 'Sense incidències actives') as active_alert_text
from gold.mart_realtime_line_status
order by line_id
