select
    line_id,
    corridor_type,
    calm_avg_delay_minutes,
    adverse_avg_delay_minutes,
    peak_precip_mm,
    peak_wind_gust_kmh,
    weather_attributed_delay_minutes,
    total_delay_minutes,
    weather_explained_share_pct
from gold.fct_weather_delay_attribution
order by weather_explained_share_pct desc
