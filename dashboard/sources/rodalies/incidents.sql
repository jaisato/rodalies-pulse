select
    alert_id,
    provider,
    line_id,
    cause,
    severity,
    description_text,
    detection_latency_seconds,
    within_5min_detection_sla,
    active_start_ts
from gold.fct_incident_detection_sla
order by active_start_ts desc
