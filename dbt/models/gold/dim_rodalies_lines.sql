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
),

base_routes as (
    select
        line_id,
        gtfs_route_id,
        line_name,
        route_color_hex,
        corridor_type
    from {{ ref('stg_gtfs_routes') }}
),

inferred_regional_routes as (
    select
        o.line_id,
        '51T9' || o.line_id as gtfs_route_id,
        case o.line_id
            when 'R12' then 'L''Hospitalet de Llobregat - Lleida Pirineus (per Manresa)'
            when 'R13' then 'Barcelona-Estació de França - Lleida (per Valls)'
            when 'R14' then 'Barcelona-Estació de França - Lleida (per Tarragona i Reus)'
            when 'R15' then 'Barcelona-Estació de França - Riba-roja d''Ebre'
            when 'R16' then 'Barcelona-Estació de França - Tortosa / Ulldecona'
            when 'R17' then 'Barcelona-Estació de França - Salou-PortAventura'
            when 'RG1' then 'L''Hospitalet de Llobregat - Figueres / Portbou (per Mataró)'
            when 'RL3' then 'Cervera - Lleida Pirineus'
            when 'RL4' then 'Lleida Pirineus - Terrassa Estació del Nord'
            when 'RT1' then 'Tarragona - Reus'
            when 'RT2' then 'L''Arboç - Salou-PortAventura'
            else 'Rodalies Catalunya (' || o.line_id || ')'
        end as line_name,
        case
            when o.line_id in ('RG1', 'R16', 'R17', 'RT2') then '#008EA8'
            when o.line_id in ('RL3', 'RL4', 'R12') then '#6E9A34'
            else '#9B4F96'
        end as route_color_hex,
        case
            when o.line_id in ('RG1', 'R16', 'R17', 'RT2') then 'coastal'
            else 'regional'
        end as corridor_type
    from observed_stops as o
    where o.line_id not in (select line_id from base_routes)
),

all_routes as (
    select * from base_routes
    union all
    select * from inferred_regional_routes
)

select
    r.line_id,
    r.gtfs_route_id,
    r.line_name,
    r.route_color_hex,
    r.corridor_type,
    coalesce(o.active_station_count, 0) as active_station_count
from all_routes as r
left join observed_stops as o
    on r.line_id = o.line_id
