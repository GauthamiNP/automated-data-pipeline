"""PostgreSQL access: idempotent loads and the attempt log."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import psycopg

from pipeline.openaq import DayFile, Measurement
from pipeline.weather import WeatherRow

SCHEMA = Path(__file__).with_name("schema.sql")


def connect(dsn: str) -> psycopg.Connection:
    return psycopg.connect(dsn, autocommit=True, connect_timeout=10)


def prepare(conn: psycopg.Connection) -> None:
    conn.execute(SCHEMA.read_text(encoding="utf-8"))


def known_etags(conn: psycopg.Connection, station_id: int) -> dict[date, str]:
    rows = conn.execute(
        "select file_date, etag from ops.file_log"
        " where station_id = %s and status = 'loaded' and etag is not null",
        (station_id,),
    )
    return dict(rows.fetchall())


def load_day(
    conn: psycopg.Connection,
    run_id: str,
    station_id: int,
    day: date,
    file: DayFile,
    on_row: Callable[[int], None] | None = None,
) -> int:
    """Replace one station-day. Rows and log entry commit together or not at all."""
    if file.status == "unchanged":
        return 0
    with conn.transaction():
        if file.status == "loaded":
            conn.execute(
                "delete from raw.air_quality where station_id = %s and file_date = %s",
                (station_id, day),
            )
            _copy_day(conn, station_id, day, file.rows, on_row)
        conn.execute(
            "insert into ops.file_log (station_id, file_date, status, row_count, etag, run_id)"
            " values (%s, %s, %s, %s, %s, %s)"
            " on conflict (station_id, file_date) do update set"
            " status = excluded.status, row_count = excluded.row_count, etag = excluded.etag,"
            " run_id = excluded.run_id, checked_at = now()"
            # A file we already hold stays loaded even if the archive loses it for a while.
            " where excluded.status = 'loaded' or ops.file_log.status = 'missing'",
            (station_id, day, file.status, len(file.rows), file.etag, run_id),
        )
    return len(file.rows)


def _copy_day(
    conn: psycopg.Connection,
    station_id: int,
    day: date,
    rows: tuple[Measurement, ...],
    on_row: Callable[[int], None] | None,
) -> None:
    with conn.cursor().copy(
        "copy raw.air_quality"
        " (station_id, file_date, sensor_id, measured_at, parameter, unit, value) from stdin"
    ) as copy:
        for i, m in enumerate(rows):
            if on_row:
                on_row(i)
            copy.write_row(
                (station_id, day, m.sensor_id, m.measured_at, m.parameter, m.unit, m.value)
            )


def load_weather(conn: psycopg.Connection, city_id: str, rows: list[WeatherRow]) -> int:
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            "insert into raw.weather_hourly (city_id, measured_at, temperature_c,"
            " relative_humidity_pct, precipitation_mm, wind_speed_ms, boundary_layer_m)"
            " values (%s, %s, %s, %s, %s, %s, %s)"
            " on conflict (city_id, measured_at) do update set"
            " temperature_c = excluded.temperature_c,"
            " relative_humidity_pct = excluded.relative_humidity_pct,"
            " precipitation_mm = excluded.precipitation_mm,"
            " wind_speed_ms = excluded.wind_speed_ms,"
            " boundary_layer_m = excluded.boundary_layer_m,"
            " loaded_at = now()",
            [(city_id, *row) for row in rows],
        )
    return len(rows)


@dataclass
class Attempt:
    rows_loaded: int | None = None


@contextmanager
def attempt(
    dsn: str, run_id: str, task: str, entity: str = "", number: int = 1
) -> Iterator[Attempt]:
    """Record a task attempt on its own connection, so a rollback cannot erase it."""
    with connect(dsn) as conn:
        attempt_id = conn.execute(
            "insert into ops.task_attempts (run_id, task, entity, attempt)"
            " values (%s, %s, %s, %s) returning attempt_id",
            (run_id, task, entity, number),
        ).fetchone()[0]
    result = Attempt()
    status, error = "failed", "interrupted"
    try:
        yield result
        status, error = "success", None
    except Exception as e:
        error = f"{type(e).__name__}: {e}"[:500]
        raise
    finally:
        with connect(dsn) as conn:
            conn.execute(
                "update ops.task_attempts set status = %s, error = %s, rows_loaded = %s,"
                " finished_at = clock_timestamp() where attempt_id = %s",
                (status, error, result.rows_loaded, attempt_id),
            )
