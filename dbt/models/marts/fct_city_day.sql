-- One row per city and day: the mean of its stations, next to that day's weather.
with air as (

    select
        city_id,
        local_date,
        round(avg(aqi))::int as aqi,
        (array_agg(main_pollutant order by aqi desc, station_id))[1] as main_pollutant,
        avg(pm25) as pm25,
        avg(pm10) as pm10,
        count(*) as stations
    from {{ ref('fct_station_day') }}
    group by 1, 2

),

weather as (

    select
        city_id,
        local_hour::date as local_date,
        avg(temperature_c) as temperature_c,
        avg(relative_humidity_pct) as relative_humidity_pct,
        sum(precipitation_mm) as precipitation_mm,
        avg(wind_speed_ms) as wind_speed_ms,
        avg(boundary_layer_m) as boundary_layer_m
    from {{ ref('stg_weather') }}
    group by 1, 2
    having count(*) >= 20

)

select
    a.city_id,
    a.local_date,
    a.aqi,
    {{ aqi_category('a.aqi') }} as category,
    a.main_pollutant,
    a.pm25,
    a.pm10,
    a.stations,
    w.temperature_c,
    w.relative_humidity_pct,
    w.precipitation_mm,
    w.wind_speed_ms,
    w.boundary_layer_m
from air as a
left join weather as w using (city_id, local_date)
