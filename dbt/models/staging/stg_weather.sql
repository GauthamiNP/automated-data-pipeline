-- Hourly weather keyed to the Indian hour it falls in. A UTC hour is on the half
-- hour in India (05:30), so each one lands in exactly one local hour.
select
    city_id,
    date_trunc('hour', measured_at at time zone 'Asia/Kolkata') as local_hour,
    temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    wind_speed_ms,
    boundary_layer_m
from {{ source('raw', 'weather_hourly') }}
