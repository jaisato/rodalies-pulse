-- Singular test: Weather attributed delay minutes cannot be negative or exceed total delay minutes
select
    line_id,
    weather_attributed_delay_minutes,
    total_delay_minutes,
    weather_explained_share_pct
from {{ ref('fct_weather_delay_attribution') }}
where weather_attributed_delay_minutes < 0.0
   or weather_attributed_delay_minutes > total_delay_minutes + 0.01
   or weather_explained_share_pct < 0.0
   or weather_explained_share_pct > 100.0
