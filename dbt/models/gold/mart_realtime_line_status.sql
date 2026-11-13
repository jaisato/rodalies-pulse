{{
    config(
        materialized = "table",
    )
}}

with recent_window as (
    select max(event_ts) - interval '3 hours' as cutoff_ts
    from {{ ref('fct_stop_punctuality') }}
),

line_live_kpis as (
    select
        f.line_id,
        count(*) as recent_events,
        round(100.0 * sum(case when f.is_on_time then 1 else 0 end) / count(*), 2) as punctuality_pct,
        round(avg(f.delay_minutes), 2) as avg_delay_minutes,
        round(quantile_cont(f.arrival_delay_seconds, 0.95), 1) as p95_delay_seconds,
        sum(case when f.is_severe_incident then 1 else 0 end) as severe_incidents,
        max(f.event_ts) as last_update_ts
    from {{ ref('fct_stop_punctuality') }} as f
    cross join recent_window as rw
    where f.event_ts >= rw.cutoff_ts
    group by f.line_id
),

latest_alerts as (
    select
        line_id,
        arg_max(description_text, feed_ts) as active_alert_text,
        arg_max(severity, feed_ts) as active_alert_severity
    from {{ ref('fct_incident_detection_sla') }}
    group by line_id
)

select
    l.line_id,
    l.line_name,
    l.route_color_hex,
    l.corridor_type,
    coalesce(k.recent_events, 0) as recent_events,
    coalesce(k.punctuality_pct, 100.0) as punctuality_pct,
    coalesce(k.avg_delay_minutes, 0.0) as avg_delay_minutes,
    coalesce(k.p95_delay_seconds, 0.0) as p95_delay_seconds,
    coalesce(k.severe_incidents, 0) as severe_incidents,
    case
        when coalesce(k.severe_incidents, 0) >= 3 or coalesce(k.punctuality_pct, 100.0) < 60.0 then 'DISRUPTED'
        when coalesce(k.punctuality_pct, 100.0) < 82.0 or al.active_alert_severity in ('WARNING', 'SEVERE') then 'DEGRADED'
        else 'OPERATIONAL'
    end as operational_status,
    al.active_alert_text,
    coalesce(w.weather_explained_share_pct, 0.0) as weather_explained_share_pct,
    k.last_update_ts
from {{ ref('dim_rodalies_lines') }} as l
left join line_live_kpis as k
    on l.line_id = k.line_id
left join latest_alerts as al
    on l.line_id = al.line_id
left join {{ ref('fct_weather_delay_attribution') }} as w
    on l.line_id = w.line_id
order by l.line_id
