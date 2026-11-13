{{
    config(
        materialized = "table",
    )
}}

with line_weather_stats as (
    select
        line_id,
        count(*) as total_observations,
        sum(case when is_adverse_weather then 1 else 0 end) as adverse_weather_obs,
        round(sum(greatest(0.0, delay_minutes)), 2) as total_delay_minutes,
        round(
            avg(case when not is_adverse_weather then greatest(0.0, delay_minutes) end),
            3
        ) as calm_avg_delay_minutes,
        round(
            avg(case when is_adverse_weather then greatest(0.0, delay_minutes) end),
            3
        ) as adverse_avg_delay_minutes,
        round(max(precip_mm), 1) as peak_precip_mm,
        round(max(wind_gust_kmh), 1) as peak_wind_gust_kmh
    from {{ ref('fct_stop_punctuality') }}
    group by line_id
),

attributed as (
    select
        line_id,
        total_observations,
        adverse_weather_obs,
        total_delay_minutes,
        coalesce(calm_avg_delay_minutes, 0.0) as calm_avg_delay_minutes,
        coalesce(adverse_avg_delay_minutes, coalesce(calm_avg_delay_minutes, 0.0)) as adverse_avg_delay_minutes,
        peak_precip_mm,
        peak_wind_gust_kmh,
        greatest(
            0.0,
            adverse_weather_obs * (
                coalesce(adverse_avg_delay_minutes, 0.0) - coalesce(calm_avg_delay_minutes, 0.0)
            )
        ) as weather_attributed_delay_minutes
    from line_weather_stats
)

select
    a.line_id,
    l.corridor_type,
    a.total_observations,
    a.adverse_weather_obs,
    a.calm_avg_delay_minutes,
    a.adverse_avg_delay_minutes,
    a.peak_precip_mm,
    a.peak_wind_gust_kmh,
    round(least(a.total_delay_minutes, a.weather_attributed_delay_minutes), 2) as weather_attributed_delay_minutes,
    a.total_delay_minutes,
    case
        when a.total_delay_minutes > 0 then round(
            100.0 * least(a.total_delay_minutes, a.weather_attributed_delay_minutes) / a.total_delay_minutes,
            2
        )
        else 0.0
    end as weather_explained_share_pct
from attributed as a
inner join {{ ref('dim_rodalies_lines') }} as l
    on a.line_id = l.line_id
