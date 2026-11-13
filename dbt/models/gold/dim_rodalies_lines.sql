{{
    config(
        materialized = "table",
    )
}}

with observed_stops as (
    select
        line_id,
        count(distinct stop_id) as active_station_count
    from {{ ref('stg_silver_stop_arrivals') }}
    group by line_id
)

select
    r.line_id,
    r.gtfs_route_id,
    r.line_name,
    r.route_color_hex,
    r.corridor_type,
    coalesce(o.active_station_count, 0) as active_station_count
from {{ ref('stg_gtfs_routes') }} as r
left join observed_stops as o
    on r.line_id = o.line_id
