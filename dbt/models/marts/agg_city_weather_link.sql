-- How closely daily PM2.5 moves with the weather in each city (Pearson's r).
-- Correlation only: season drives both sides.
select
    city_id,
    count(*) filter (where pm25 is not null and boundary_layer_m is not null) as days,
    corr(pm25, boundary_layer_m) as r_boundary_layer,
    corr(pm25, wind_speed_ms) as r_wind,
    corr(pm25, temperature_c) as r_temperature,
    avg(pm25) filter (where precipitation_mm >= 1) as pm25_wet_days,
    avg(pm25) filter (where precipitation_mm < 1) as pm25_dry_days,
    count(*) filter (where precipitation_mm >= 1) as wet_days
from {{ ref('fct_city_day') }}
group by 1
