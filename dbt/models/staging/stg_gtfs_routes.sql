{{
    config(
        materialized = "view",
    )
}}

-- Canonicalizes Rodalies route codes & hex colors from static GTFS
select
    trim(route_id) as line_id,
    trim(gtfs_route_id) as gtfs_route_id,
    trim(route_long_name) as line_name,
    '#' || upper(trim(route_color)) as route_color_hex,
    trim(corridor_type) as corridor_type
from {{ source('raw_silver', 'gtfs_routes') }}
where trim(route_id) is not null
