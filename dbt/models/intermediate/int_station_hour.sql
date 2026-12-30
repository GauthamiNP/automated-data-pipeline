select
    station_id,
    pollutant,
    date_trunc('hour', local_time) as local_hour,
    avg(value_ugm3) as value_ugm3,
    count(*) as readings
from {{ ref('int_readings_checked') }}
where reject_reason is null
group by 1, 2, 3
