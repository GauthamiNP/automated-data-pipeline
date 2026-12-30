"""Turn the marts and the run log into the one JSON file the dashboard reads."""

import json
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

QUERIES = {
    "cities": """
        select c.city_id as id, c.city as name, c.state,
            l.days, round(l.r_boundary_layer::numeric, 2)::float as r_boundary_layer,
            round(l.r_wind::numeric, 2)::float as r_wind
        from reference.cities as c
        left join marts.agg_city_weather_link as l using (city_id)
        order by c.city
    """,
    "city_days": """
        select city_id as city, local_date::text as date, aqi, category, main_pollutant as main,
            round(pm25::numeric, 1)::float as pm25,
            round(boundary_layer_m::numeric)::int as mixing_m,
            round(wind_speed_ms::numeric, 1)::float as wind,
            round(precipitation_mm::numeric, 1)::float as rain
        from marts.fct_city_day
        order by city_id, local_date
    """,
    "hours": """
        select city_id as city, hour_of_day as hour, round(pm25::numeric, 1)::float as pm25
        from marts.agg_city_hour_profile
        order by city_id, hour_of_day
    """,
    "events": """
        select event_date::text as date, event as name from reference.events order by event_date
    """,
    "stations": """
        select s.station, s.city,
            count(*)::int as days,
            count(*) filter (where q.file_status = 'missing')::int as missing_files,
            round(100 * avg(q.completeness), 1)::float as completeness,
            sum(q.rejected_readings)::int as rejected
        from marts.fct_station_quality as q
        inner join marts.dim_station as s using (station_id)
        group by 1, 2
        order by completeness, s.station
    """,
    "readings": """
        select coalesce(reject_reason, 'accepted') as verdict, count(*)::int as readings
        from intermediate.int_readings_checked
        group by 1
        order by readings desc
    """,
    # A run is judged by the last attempt of each of its tasks. It is partial when it
    # published without one of its sources. The export itself is left out because it is
    # still running when this is read.
    "runs": """
        with last_attempts as (
            select distinct on (run_id, task, entity) *
            from ops.task_attempts
            where task <> 'export_dashboard'
            order by run_id, task, entity, attempt_id desc
        ),
        verdicts as (
            select run_id,
                case when bool_or(status = 'failed' and task not like 'ingest%') then 'failed'
                    when bool_or(status = 'running') then 'unfinished'
                    when bool_or(status = 'failed') then 'partial'
                    else 'success' end as status
            from last_attempts
            group by 1
        )
        select a.run_id as id, v.status, min(a.started_at) as started,
            round(extract(epoch from max(a.finished_at) - min(a.started_at)))::int as seconds,
            count(distinct (a.task, a.entity))::int as tasks,
            (count(*) - count(distinct (a.task, a.entity)))::int as retries,
            coalesce(sum(a.rows_loaded), 0)::int as rows_loaded
        from ops.task_attempts as a
        inner join verdicts as v using (run_id)
        where a.task <> 'export_dashboard'
        group by 1, 2
        order by started desc
        limit 12
    """,
    # Sources that failed the same way in the same step of a run share a row.
    "failures": """
        select a.run_id as run, a.task, min(a.entity) as entity,
            count(distinct a.entity)::int as entities, count(*)::int as attempts,
            a.error, min(a.started_at) as at,
            bool_and(exists (
                select 1 from ops.task_attempts as b
                where b.run_id = a.run_id and b.task = a.task and b.entity = a.entity
                    and b.attempt_id > a.attempt_id and b.status = 'success'
            )) as recovered
        from ops.task_attempts as a
        where a.status = 'failed'
        group by a.run_id, a.task, a.error
        order by at desc
        limit 12
    """,
    "checks": """
        select status, count(*)::int as count
        from ops.dbt_results
        where resource_type in ('test', 'unit_test')
            and run_id = (select run_id from ops.dbt_results order by finished_at desc limit 1)
        group by 1
    """,
}


def _plain(value: object) -> str:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat(timespec="seconds")
    raise TypeError(f"cannot write {type(value).__name__} as JSON")


def collect(conn: psycopg.Connection) -> dict:
    with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        # One snapshot, so every panel describes the same moment.
        cur.execute("set transaction isolation level repeatable read, read only")
        data = {name: cur.execute(sql).fetchall() for name, sql in QUERIES.items()}
    dates = [row["date"] for row in data["city_days"]]
    if not dates:
        raise ValueError("the marts are empty, refusing to publish an empty dashboard")
    return {
        "generated_at": datetime.now(UTC),
        "first_date": min(dates),
        "last_date": max(dates),
        **data,
    }


def write(data: dict, path: Path) -> None:
    """Swap the file in whole, so a reader never sees half of it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as f:
            json.dump(data, f, default=_plain, ensure_ascii=False, separators=(",", ":"))
        os.chmod(temporary, 0o644)
        os.replace(temporary, path)
    except BaseException:
        os.unlink(temporary)
        raise
