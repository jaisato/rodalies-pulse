{{
    config(
        materialized = "table",
    )
}}

with base_stops as (
    select
        stop_id,
        stop_name,
        stop_lat,
        stop_lon,
        weather_station_id,
        comarca
    from {{ ref('stg_gtfs_stops') }}
),

inferred_live_stops as (
    select distinct
        a.stop_id,
        case
            when a.stop_name is not null and a.stop_name != 'Estació Desconeguda' then a.stop_name
            else 'Estació ADIF ' || a.stop_id
        end as stop_name,
        41.3851 as stop_lat,
        2.1734 as stop_lon,
        coalesce(a.weather_station_id, '0200E') as weather_station_id,
        coalesce(a.comarca, 'Catalunya') as comarca
    from {{ ref('stg_silver_stop_arrivals') }} as a
    where a.stop_id not in (select stop_id from base_stops)
)

select * from base_stops
union all
select * from inferred_live_stops
