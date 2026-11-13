-- Singular SLA test: Silver layer must contain strictly 0 duplicate (trip_id, stop_id, event_ts) keys
select
    trip_id,
    stop_id,
    event_ts,
    count(*) as duplicate_cnt
from {{ ref('fct_stop_punctuality') }}
group by trip_id, stop_id, event_ts
having count(*) > 1
