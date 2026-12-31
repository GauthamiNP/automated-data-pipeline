-- PM2.5 readings per station and day against the 96 a day a station can send.
with days as (

    select station_id, local_time::date as local_date,
        count(*) filter (where pollutant = 'pm25' and reject_reason is null) as good_readings,
        count(*) filter (where reject_reason is not null) as rejected_readings
    from {{ ref('int_readings_checked') }}
    group by 1, 2

)

select
    f.station_id,
    f.file_date as local_date,
    f.status as file_status,
    coalesce(d.good_readings, 0) as good_readings,
    coalesce(d.rejected_readings, 0) as rejected_readings,
    least(coalesce(d.good_readings, 0) / 96.0, 1) as completeness
from {{ source('ops', 'file_log') }} as f
left join days as d on d.station_id = f.station_id and d.local_date = f.file_date
-- Days after the newest file are not missing, they have not been published yet.
where f.file_date <= (
    select max(file_date) from {{ source('ops', 'file_log') }} where status = 'loaded'
)
