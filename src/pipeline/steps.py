"""The pipeline's steps. Airflow and the command line both call these."""

import json
import os
import subprocess
from datetime import date, timedelta

import requests

from pipeline import export, openaq, warehouse, weather
from pipeline.config import ROOT, City, Settings, Station, stations
from pipeline.errors import QualityGateError
from pipeline.faults import Fault

MIN_COVERAGE = 0.75
ARCHIVE_LAG_DAYS = 4
LOOKBACK_DAYS = 7
FIRST_RUN_DAYS = 85  # Open-Meteo's free forecast API reaches back about 90 days

# dbt runs one layer at a time, so a failure shows up as the layer that broke.
LAYERS = {
    "staging": ("path:seeds", "path:models/staging"),
    "intermediate": ("path:models/intermediate",),
    "marts": ("path:models/marts",),
}


def days(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def ingest_air_quality(
    settings: Settings,
    run_id: str,
    station: Station,
    start: date,
    end: date,
    *,
    attempt: int = 1,
    fault: Fault = Fault(),
) -> int:
    """Load a station's day files. Each day commits, so a retry resumes where this stopped."""
    with (
        warehouse.attempt(
            settings.warehouse_dsn, run_id, "ingest_air_quality", station.station, attempt
        ) as log,
        warehouse.connect(settings.warehouse_dsn) as conn,
        requests.Session() as session,
    ):
        log.rows_loaded = 0
        etags = warehouse.known_etags(conn, station.station_id)
        fault.before_fetch(station.station_id, attempt)
        for day in days(start, end):
            crash = fault.during_load(station.station_id, attempt)
            # An unchanged file never reaches the load step, so force one when testing it.
            etag = None if crash else etags.get(day)
            file = openaq.fetch_day(session, settings.openaq_url, station.station_id, day, etag)
            log.rows_loaded += warehouse.load_day(
                conn, run_id, station.station_id, day, file, crash
            )
        return log.rows_loaded


def ingest_weather(
    settings: Settings, run_id: str, city: City, start: date, end: date, *, attempt: int = 1
) -> int:
    with (
        warehouse.attempt(
            settings.warehouse_dsn, run_id, "ingest_weather", city.city_id, attempt
        ) as log,
        warehouse.connect(settings.warehouse_dsn) as conn,
        requests.Session() as session,
    ):
        rows = weather.fetch(session, settings.open_meteo_url, city, start, end)
        log.rows_loaded = warehouse.load_weather(conn, city.city_id, rows)
        return log.rows_loaded


def check_coverage(
    settings: Settings, run_id: str, start: date, end: date, *, attempt: int = 1
) -> float:
    """Stop the run before it transforms a window that is mostly missing."""
    with (
        warehouse.attempt(settings.warehouse_dsn, run_id, "check_coverage", "", attempt),
        warehouse.connect(settings.warehouse_dsn) as conn,
    ):
        ids = [s.station_id for s in stations()]
        loaded = conn.execute(
            "select count(*) from ops.file_log where status = 'loaded'"
            " and station_id = any(%s) and file_date between %s and %s",
            (ids, start, end),
        ).fetchone()[0]
        coverage = loaded / (len(ids) * len(days(start, end)))
        if coverage < MIN_COVERAGE:
            raise QualityGateError(
                f"{coverage:.0%} of station days arrived, {MIN_COVERAGE:.0%} needed"
            )
        return coverage


def dbt_build(settings: Settings, run_id: str, layer: str, *, attempt: int = 1) -> None:
    """Build and test one layer. A failed test fails the step and skips what depends on it."""
    with warehouse.attempt(settings.warehouse_dsn, run_id, f"dbt_{layer}", "", attempt):
        project = ROOT / "dbt"
        target = os.environ.get("DBT_TARGET_PATH", str(project / "target"))
        results = os.path.join(target, "run_results.json")
        if os.path.exists(results):
            os.remove(results)
        done = subprocess.run(
            [
                *(settings.dbt_bin, "build", "--select", *LAYERS[layer]),
                *("--indirect-selection", "buildable"),
                *("--project-dir", project, "--profiles-dir", project, "--target-path", target),
            ],
            check=False,
        )
        failed = _record_dbt(settings, run_id, results)
        if done.returncode:
            raise RuntimeError(
                f"dbt build of {layer} failed: {', '.join(failed) or 'see the task log'}"
            )


def _record_dbt(settings: Settings, run_id: str, path: str) -> list[str]:
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        results = json.load(f)["results"]
    rows = [
        (
            run_id,
            r["unique_id"].split(".")[2],
            r["unique_id"].split(".")[0],
            r["status"],
            r.get("failures"),
            r["execution_time"],
        )
        for r in results
    ]
    with warehouse.connect(settings.warehouse_dsn) as conn, conn.cursor() as cur:
        cur.executemany(
            "insert into ops.dbt_results (run_id, node, resource_type, status, failures, seconds)"
            " values (%s, %s, %s, %s, %s, %s)",
            rows,
        )
    return [r[1] for r in rows if r[3] in ("error", "fail")]


def export_dashboard(settings: Settings, run_id: str, *, attempt: int = 1) -> None:
    with (
        warehouse.attempt(settings.warehouse_dsn, run_id, "export_dashboard", "", attempt),
        warehouse.connect(settings.warehouse_dsn) as conn,
    ):
        export.write(export.collect(conn), settings.export_path)


def default_window(settings: Settings, today: date) -> tuple[date, date]:
    """The first run fills the dashboard's history. Later runs re-check the last week.

    The archive publishes a day three to four days late, and sometimes later still, so a
    week's overlap picks up stragglers. Unchanged files cost one 304 response each.
    """
    with warehouse.connect(settings.warehouse_dsn) as conn:
        empty = conn.execute("select not exists (select from ops.file_log)").fetchone()[0]
    end = today - timedelta(days=ARCHIVE_LAG_DAYS)
    length = FIRST_RUN_DAYS if empty else LOOKBACK_DAYS
    return end - timedelta(days=length - 1), end
