-- AQI per station and day: the worst pollutant's sub-index, given at least three
-- pollutants of which one is PM2.5 or PM10 (CPCB's rule).
select
    d.station_id,
    s.city_id,
    d.local_date,
    round(max(d.sub_index))::int as aqi,
    (array_agg(d.pollutant order by d.sub_index desc, d.pollutant))[1] as main_pollutant,
    count(*) as pollutants,
    max(d.concentration) filter (where d.pollutant = 'pm25') as pm25,
    max(d.concentration) filter (where d.pollutant = 'pm10') as pm10
from {{ ref('int_station_day_pollutant') }} as d
inner join {{ ref('dim_station') }} as s using (station_id)
group by 1, 2, 3
having count(*) >= 3 and bool_or(d.pollutant in ('pm25', 'pm10'))
