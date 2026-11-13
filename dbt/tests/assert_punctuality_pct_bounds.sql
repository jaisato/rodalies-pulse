-- Singular test: Punctuality percentage must stay strictly within [0.0, 100.0]
select
    line_hour_key,
    punctuality_pct
from {{ ref('fct_line_hourly_punctuality') }}
where punctuality_pct < 0.0 or punctuality_pct > 100.0
