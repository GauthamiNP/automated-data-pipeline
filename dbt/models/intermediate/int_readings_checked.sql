-- Every reading with a verdict. Bad readings are labelled, not deleted, so the
-- dashboard can show how many were set aside and why.
with typical as (

    select
        station_id,
        pollutant,
        percentile_cont(0.5) within group (order by value_ugm3) as median
    from {{ ref('stg_air_quality') }}
    group by 1, 2

),

changes as (

    select
        *,
        value_ugm3 is distinct from lag(value_ugm3) over (
            partition by station_id, pollutant order by measured_at
        ) as is_change
    from {{ ref('stg_air_quality') }}

),

streaks as (

    select
        *,
        sum(is_change::int) over (
            partition by station_id, pollutant order by measured_at
        ) as streak_id
    from changes

),

measured as (

    select
        *,
        count(*) over (partition by station_id, pollutant, streak_id) as streak_length
    from streaks

),

-- Sunlight makes ground-level ozone, so it peaks in the afternoon. A sensor that
-- reads high before dawn and low after lunch is faulty: Manali Village in Chennai
-- did this for 39 days and would have put the city at 'Very poor'.
ozone_nights as (

    select
        station_id,
        pollutant,
        local_time::date as local_date
    from {{ ref('stg_air_quality') }}
    where pollutant = 'o3'
    group by 1, 2, 3
    having avg(value_ugm3) filter (where extract(hour from local_time) < 6) > 100
        and avg(value_ugm3) filter (where extract(hour from local_time) < 6)
        > coalesce(avg(value_ugm3) filter (where extract(hour from local_time) between 12 and 16), 0)

)

select
    m.station_id,
    m.pollutant,
    m.measured_at,
    m.local_time,
    m.value_ugm3,
    case
        when m.value_ugm3 < 0 then 'negative'
        when m.value_ugm3 > p.max_plausible_ugm3 then 'implausibly high'
        -- Diwali night in Delhi reaches 8 times the median, a faulty sensor 40 times.
        when m.pollutant in ('pm25', 'pm10') and m.value_ugm3 > 20 * t.median then 'spike'
        when m.streak_length >= {{ var('stuck_readings', 24) }} then 'stuck sensor'
        when n.station_id is not null then 'ozone at night'
    end as reject_reason
from measured as m
inner join {{ ref('pollutants') }} as p using (pollutant)
inner join typical as t using (station_id, pollutant)
left join ozone_nights as n
    on n.station_id = m.station_id
    and n.pollutant = m.pollutant
    and n.local_date = m.local_time::date
