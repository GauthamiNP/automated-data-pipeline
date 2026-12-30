-- The daily figure the Indian AQI uses: a 24-hour mean, or for ozone the highest
-- 8-hour mean. A day needs 16 hours of data and an ozone window needs 6.
with hourly as (

    select
        *,
        avg(value_ugm3) over last_8h as mean_8h,
        count(*) over last_8h as hours_8h
    from {{ ref('int_station_hour') }}
    window last_8h as (
        partition by station_id, pollutant order by local_hour
        range between interval '7 hours' preceding and current row
    )

),

daily as (

    select
        station_id,
        pollutant,
        local_hour::date as local_date,
        count(*) as hours,
        case
            when pollutant = 'o3' then max(mean_8h) filter (where hours_8h >= 6)
            else avg(value_ugm3)
        end as concentration
    from hourly
    group by 1, 2, 3

),

complete as (

    select * from daily where hours >= {{ var('min_hours', 16) }} and concentration is not null

)

select
    d.station_id,
    d.pollutant,
    d.local_date,
    d.hours,
    d.concentration,
    -- Beyond the last breakpoint the index is capped at 500.
    coalesce(
        b.index_low
        + (d.concentration - b.conc_low)
        * (b.index_high - b.index_low) / (b.conc_high - b.conc_low),
        500
    ) as sub_index
from complete as d
left join {{ ref('aqi_breakpoints') }} as b
    on b.pollutant = d.pollutant
    and d.concentration >= b.conc_low
    and d.concentration < b.conc_high
