{{
    config(
        materialized = "table",
    )
}}

select
    line_id || '|' || strftime(observation_hour, '%Y-%m-%dT%H:00:00Z') as line_hour_key,
    line_id,
    observation_hour,
    time_band,
    count(*) as stop_events_count,
    sum(case when is_on_time then 1 else 0 end) as on_time_count,
    round(100.0 * sum(case when is_on_time then 1 else 0 end) / count(*), 2) as punctuality_pct,
    round(avg(delay_minutes), 2) as avg_delay_minutes,
    round(quantile_cont(arrival_delay_seconds, 0.50), 1) as p50_delay_seconds,
    round(quantile_cont(arrival_delay_seconds, 0.95), 1) as p95_delay_seconds,
    sum(case when is_severe_incident then 1 else 0 end) as severe_incident_count
from {{ ref('fct_stop_punctuality') }}
group by line_id, observation_hour, time_band
