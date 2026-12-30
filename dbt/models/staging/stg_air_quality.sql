-- One row per station, pollutant and reading, in µg/m³ and Indian time.
--
-- Units: until 7 December 2026 the archive labels NO2 and SO2 from these stations
-- 'ppb', and from the 8th 'µg/m³'. A real change of unit would multiply NO2 by 1.88.
-- The station medians did not move (ratio 1.01 across the switch, 22 stations), so the
-- old label was wrong and the values were µg/m³ all along. They are not converted.
with ranked as (

    select
        m.station_id,
        m.parameter as pollutant,
        m.measured_at,
        -- Readings are stamped at the end of their 15 minutes, so 00:00 is yesterday's.
        (m.measured_at at time zone 'Asia/Kolkata') - interval '1 second' as local_time,
        m.value as value_ugm3,
        m.unit as unit_label,
        row_number() over (
            partition by m.station_id, m.parameter, m.measured_at
            order by m.file_date desc, m.sensor_id desc
        ) as preference
    from {{ source('raw', 'air_quality') }} as m

)

select station_id, pollutant, measured_at, local_time, value_ugm3, unit_label
from ranked
where preference = 1
