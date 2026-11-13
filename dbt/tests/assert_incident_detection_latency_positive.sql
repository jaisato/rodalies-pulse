-- Singular test: Incident detection latency must always be strictly positive
select
    alert_id,
    detection_latency_seconds
from {{ ref('fct_incident_detection_sla') }}
where detection_latency_seconds <= 0.0
