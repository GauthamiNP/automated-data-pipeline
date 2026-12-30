-- The average day: mean PM2.5 by hour, every station weighted equally.
with by_station as (

    select
        s.city_id,
        h.station_id,
        extract(hour from h.local_hour)::int as hour_of_day,
        avg(h.value_ugm3) as pm25,
        count(*) as hours
    from {{ ref('int_station_hour') }} as h
    inner join {{ ref('dim_station') }} as s using (station_id)
    where h.pollutant = 'pm25'
    group by 1, 2, 3

)

select city_id, hour_of_day, avg(pm25) as pm25, sum(hours)::int as hours
from by_station
group by 1, 2
